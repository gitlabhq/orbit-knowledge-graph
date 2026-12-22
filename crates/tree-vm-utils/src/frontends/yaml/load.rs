use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use pest::Parser;
use pest::iterators::Pair;
use rustc_hash::{FxHashMap, FxHashSet};
use twox_hash::XxHash3_128;

use tree_vm_next::base::symbols::{LABELLED, NAMED, Sym};
use tree_vm_next::base::val::{Val, Vals, kind_bit};
use tree_vm_next::program::{Phase, Program, Quant};

use crate::compile::{CompiledVariants, compile};
use crate::ir::{
    Body, Call, Case, Define, Elem, Expr, FrontendPlan, Head, Item, RawPass, Scope, Text,
    collect_captures, root_path,
};

#[derive(pest_derive::Parser)]
#[grammar = "frontends/yaml/rules.pest"]
struct Rules;

type JsonValue = serde_json::Value;
type TagFlags = FxHashMap<Sym, bool>;

struct ParserCtx {
    long_strings: FxHashMap<Sym, Box<str>>,
    tags: TagFlags,
    next_call_id: u32,
    root: Sym,
    edges: Vec<Sym>,
    attrs: Vec<Sym>,
    scope_kinds: Vals,
    mount_kind: Sym,
}

impl ParserCtx {
    fn new() -> Self {
        let mut ctx = Self {
            long_strings: FxHashMap::default(),
            tags: TagFlags::default(),
            next_call_id: 1,
            root: Sym::EMPTY,
            edges: Vec::new(),
            attrs: Vec::new(),
            scope_kinds: Vals::new(),
            mount_kind: Sym::EMPTY,
        };
        ctx.root = ctx.intern("ROOT");
        ctx
    }

    fn alloc_call_id(&mut self) -> u32 {
        let id = self.next_call_id;
        self.next_call_id += 1;
        id
    }

    fn intern(&mut self, text: &str) -> Sym {
        let sym = Sym::from_str(text);
        if !sym.is_inline() {
            self.long_strings.entry(sym).or_insert_with(|| text.into());
        }
        sym
    }

    fn tail_sym(&mut self, text: &str) -> Sym {
        self.intern(&text[1..])
    }

    fn val_sym(&mut self, text: &str) -> Val {
        Val::Str(self.intern(text))
    }

    fn resolve_owned(&self, sym: Sym) -> String {
        if let Some(inline) = sym.decode_inline() {
            return inline.as_str().to_owned();
        }
        self.long_strings
            .get(&sym)
            .map(|s| s.to_string())
            .unwrap_or_default()
    }

    fn parse_rule<'s>(&mut self, rule: Rule, src: &'s str) -> Result<Pair<'s, Rule>, String> {
        let pair = Rules::parse(rule, src)
            .map_err(|err| format!("{rule:?} {src:?}: {err}"))?
            .next()
            .expect("pair");
        for tag in pair
            .clone()
            .into_inner()
            .flatten()
            .filter(|node| node.as_rule() == Rule::tag)
        {
            let mut inner = tag.into_inner();
            let key = self.tail_sym(inner.next().expect("key").as_str());
            *self.tags.entry(key).or_insert(true) &= inner.next().is_none();
        }
        Ok(pair)
    }

    fn parse_pattern(&mut self, src: &str) -> Result<Elem, String> {
        let alts = self
            .parse_rule(Rule::pattern, src)?
            .into_inner()
            .filter(|pair| pair.as_rule() == Rule::item)
            .map(|pair| self.parse_item(pair).elem)
            .collect();
        Ok(one_or(alts, Elem::Alt))
    }

    fn parse_value(&mut self, src: &str) -> Result<Expr, String> {
        let pair = next_pair(self.parse_rule(Rule::value, src)?);
        Ok(self.parse_expr(pair))
    }

    fn parse_term(&mut self, pair: Pair<'_, Rule>) -> Elem {
        let nodes = pair
            .into_inner()
            .map(|node_pair| {
                let mut inner = node_pair.into_inner();
                let mut neg = false;
                let mut heads = Vec::new();
                for head in inner.next().expect("head").into_inner() {
                    match (head.as_rule(), head.as_str()) {
                        (Rule::neg, _) => neg = true,
                        (Rule::data, text) => heads.push(Head::Data(self.tail_sym(text))),
                        (Rule::var, text) => heads.push(Head::Hole(self.sigil(text))),
                        (Rule::string, text) => heads.push(Head::Kind(self.intern(unquote(text)))),
                        (_, "_") => heads.push(Head::Any),
                        (_, kind) => heads.push(Head::Kind(self.intern(kind))),
                    }
                }
                if neg {
                    heads = vec![Head::Not(heads)];
                } else if heads.iter().all(|head| matches!(head, Head::Any)) {
                    heads = vec![Head::Any];
                }
                let items = inner.map(|item_pair| self.parse_item(item_pair)).collect();
                Elem::Node(heads, items)
            })
            .collect();
        one_or(nodes, Elem::Alt)
    }

    fn parse_item(&mut self, pair: Pair<'_, Rule>) -> Item {
        let mut out = Item {
            neg: false,
            field: None,
            elem: Elem::Any,
            quant: Quant::One,
        };
        for child in pair.into_inner() {
            match child.as_rule() {
                Rule::neg => out.neg = true,
                Rule::quant => {
                    out.quant = if child.as_str() == "?" {
                        Quant::Opt
                    } else {
                        Quant::Star
                    };
                }
                Rule::field => {
                    let mut field_inner = child.into_inner();
                    out.field = Some(self.intern(field_inner.next().expect("name").as_str()));
                    for entry in field_inner {
                        if entry.as_rule() == Rule::neg {
                            out.neg = true;
                        } else {
                            out.elem = self.parse_elem(entry);
                        }
                    }
                }
                _ => out.elem = self.parse_elem(child),
            }
        }
        out
    }

    fn parse_text(&mut self, pair: Pair<'_, Rule>) -> Text {
        match pair.as_rule() {
            Rule::string => Text::Lit(self.intern(unquote(pair.as_str()))),
            Rule::regex => {
                let body = unquote(pair.as_str()).replace("\\/", "/");
                Text::Regex(self.intern(&body))
            }
            Rule::data | Rule::var => Text::Hole(self.sigil(pair.as_str())),
            Rule::splice => self.parse_text(next_pair(pair)),
            Rule::hole => Text::Hole(self.parse_expr(next_pair(pair))),
            _ => Text::Lit(self.intern(pair.as_str())),
        }
    }

    fn parse_elem(&mut self, pair: Pair<'_, Rule>) -> Elem {
        match pair.as_rule() {
            Rule::term => self.parse_term(pair),
            Rule::text => Elem::Text(self.parse_text(next_pair(pair))),
            Rule::tag => {
                let mut inner = pair.into_inner();
                let key = self.tail_sym(inner.next().expect("key").as_str());
                let text = inner.next().map(|next| self.parse_text(next));
                Elem::Tag(key, text)
            }
            Rule::hole => {
                let mut inner = pair.into_inner();
                let expr = self.parse_expr(inner.next().expect("expr"));
                let rekind = inner.next().map(|rk| self.intern(next_pair(rk).as_str()));
                Elem::Hole(expr, rekind)
            }
            Rule::extend => {
                let mut inner = pair.into_inner();
                let name = self.intern(unquote(inner.next().expect("open").as_str()));
                let items = inner.map(|item_pair| self.parse_item(item_pair)).collect();
                Elem::Extend(name, items)
            }
            Rule::capture => {
                let mut inner = pair.into_inner();
                let name = self.tail_sym(inner.next().expect("var").as_str());
                let mut test = None;
                let mut rekind = None;
                for part in inner {
                    match part.as_rule() {
                        Rule::term => test = Some((false, Box::new(self.parse_term(part)))),
                        Rule::neg_term => {
                            test = Some((true, Box::new(self.parse_term(next_pair(part)))))
                        }
                        Rule::rekind => rekind = Some(self.intern(next_pair(part).as_str())),
                        _ => {}
                    }
                }
                Elem::Capture(name, test, rekind)
            }
            _ => Elem::Any,
        }
    }

    fn sigil(&mut self, text: &str) -> Expr {
        match text.split_at(1) {
            ("%", name) => Expr::Data(self.intern(name)),
            (_, name) => Expr::Var(self.intern(name)),
        }
    }

    fn parse_atom(&mut self, pair: Pair<'_, Rule>) -> Expr {
        match pair.as_rule() {
            Rule::lambda => {
                let mut inner = pair.into_inner();
                let param = self.tail_sym(inner.next().expect("var").as_str());
                let body = self.parse_expr(inner.next().expect("body"));
                Expr::Lambda(vec![param], Arc::new(body))
            }
            Rule::call => self.parse_call(pair, None),
            Rule::term | Rule::hole | Rule::extend => Expr::Term(Arc::new(self.parse_elem(pair))),
            Rule::var | Rule::data => self.sigil(pair.as_str()),
            Rule::string => Expr::Lit(self.val_sym(unquote(pair.as_str())).one()),
            Rule::number => Expr::Lit(Val::Int(pair.as_str().parse().unwrap_or(0)).one()),
            Rule::literal if pair.as_str() == "none" => Expr::Lit(Val::Stop.one()),
            Rule::literal if pair.as_str() == "false" => Expr::Lit(Default::default()),
            _ => Expr::Lit(self.val_sym(pair.as_str()).one()),
        }
    }

    fn parse_call(&mut self, pair: Pair<'_, Rule>, first: Option<Expr>) -> Expr {
        let mut inner = pair.into_inner();
        let func_name = inner.next().expect("path").as_str();
        let func_sym = self.intern(func_name);
        let mut args: Vec<Expr> = first.into_iter().collect();
        let mut named = Vec::new();

        for arg in inner.next().into_iter().flat_map(|list| list.into_inner()) {
            if arg.as_rule() == Rule::named {
                let mut pair_inner = arg.into_inner();
                let name = self.intern(pair_inner.next().expect("name").as_str());
                let value = pair_inner.next().expect("val");
                let text = value.as_str().trim();
                let is_bare_ident = text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    && !matches!(text, "none" | "true" | "false" | "opaque")
                    && !text.chars().all(|c| c.is_ascii_digit());
                let expr = if is_bare_ident {
                    Expr::Lit(self.val_sym(text).one())
                } else {
                    self.parse_expr(value)
                };
                named.push((name, expr));
            } else {
                args.push(self.parse_expr(arg));
            }
        }
        self.desugar_call(func_name, func_sym, args, named)
    }

    fn desugar_call(
        &mut self,
        name: &str,
        f: Sym,
        mut args: Vec<Expr>,
        mut named: Vec<(Sym, Expr)>,
    ) -> Expr {
        let empty = || Expr::Lit(Vals::new());
        match name {
            "if" => {
                let mut it = args.into_iter();
                return Expr::If(
                    Box::new(it.next().unwrap_or_else(empty)),
                    Box::new(it.next().unwrap_or_else(empty)),
                    Box::new(it.next().unwrap_or_else(empty)),
                );
            }
            "with" => {
                let mut it = args.into_iter();
                let val_e = it.next().unwrap_or_else(empty);
                return match it.next().unwrap_or_else(empty) {
                    Expr::Lambda(ps, b) => {
                        Expr::With(Box::new(val_e), ps.first().copied(), Box::new((*b).clone()))
                    }
                    other => Expr::With(Box::new(val_e), None, Box::new(other)),
                };
            }
            "emit" => {
                if named.is_empty()
                    && let Some(e) = args.pop()
                {
                    args.push(Expr::Lambda(Vec::new(), Arc::new(e)));
                }
            }
            "edge" => {
                if let Some(Expr::Lit(vs)) = args.first()
                    && let Some(&Val::Str(ks)) = vs.first()
                {
                    args[0] = self
                        .edges
                        .iter()
                        .position(|&e| e == ks)
                        .map_or_else(empty, |i| Expr::Lit(Val::Int(i as i64).one()));
                }
                args.resize_with(args.len().max(3), empty);
                for attr_sym in self.attrs.clone() {
                    let expr = named
                        .iter()
                        .position(|(k, _)| *k == attr_sym)
                        .map_or_else(|| Expr::Lit(Val::Stop.one()), |p| named.remove(p).1);
                    args.push(expr);
                }
                named.clear();
            }
            "group" if args.len() >= 3 => {
                let g = self.intern("__grp");
                let call = match &args[2] {
                    Expr::Call(n) => Some(Call {
                        f: n.f,
                        args: std::iter::once(Expr::Var(g))
                            .chain(n.args.iter().cloned())
                            .collect(),
                        named: n.named.clone(),
                    }),
                    Expr::Lit(vs) if let Some(&Val::Str(rf)) = vs.first() => Some(Call {
                        f: rf,
                        args: vec![Expr::Var(g)],
                        named: Vec::new(),
                    }),
                    _ => None,
                };
                if let Some(c) = call {
                    args[2] = Expr::Lambda(vec![g], Arc::new(Expr::Call(Arc::new(c))));
                }
            }
            "intersect" | "difference" => {
                for a in args.iter_mut().skip(1) {
                    if let Expr::Term(e) = a {
                        *a = Expr::Pat {
                            elem: Arc::clone(e),
                            bind_root: false,
                        };
                    }
                }
            }
            "reach" => self.desugar_reach(&mut args, &mut named),
            "parse" => named.push((
                Sym::inline("mount_kind"),
                Expr::Lit(Val::Str(self.mount_kind).one()),
            )),
            _ => {}
        }
        Expr::Call(Arc::new(Call { f, args, named }))
    }

    fn desugar_reach(&mut self, args: &mut [Expr], named: &mut Vec<(Sym, Expr)>) {
        let call_id = self.alloc_call_id();
        for a in args.iter_mut().skip(2) {
            if let Expr::Term(e) = a {
                *a = Expr::Pat {
                    elem: Arc::clone(e),
                    bind_root: false,
                };
            }
        }
        if let Some(Expr::Term(pat)) = args.get(1).cloned() {
            let mut by_params = vec![self.root];
            collect_captures(&pat, &mut by_params);
            args[1] = Expr::Pat {
                elem: pat,
                bind_root: true,
            };
            if args
                .iter()
                .skip(2)
                .any(|a| matches!(a, Expr::Lit(v) if v.first() == Some(&Val::Int(1))))
            {
                named.push((
                    Sym::inline("stop_kinds"),
                    Expr::Lit(self.scope_kinds.clone()),
                ));
            }
            if let Some(e) = named.iter_mut().find(|(k, _)| *k == Sym::inline("by")) {
                let inner = std::mem::replace(&mut e.1, Expr::Lit(Vals::new()));
                e.1 = Expr::Lambda(by_params, Arc::new(inner));
            }
            if let Some(e) = named.iter_mut().find(|(k, _)| *k == Sym::inline("key"))
                && !is_cheap_key(&e.1)
            {
                let inner = std::mem::replace(&mut e.1, Expr::Lit(Vals::new()));
                e.1 = Expr::Lambda(Vec::new(), Arc::new(inner));
            }
            named.push((
                Sym::inline("site"),
                Expr::Lit(Val::Int(call_id as i64).one()),
            ));
            return;
        }
        if let Some(Expr::Lit(vs)) = args.get(1)
            && let Some(&Val::Str(sym)) = vs.first()
        {
            let s = self.resolve_owned(sym);
            if s == "scope" {
                named.push((
                    Sym::inline("scope_kinds"),
                    Expr::Lit(self.scope_kinds.clone()),
                ));
            } else {
                let (en, an) = s.split_once('.').unwrap_or((&s, ""));
                let es = self.intern(en);
                if let Some(ki) = self.edges.iter().position(|&e| e == es) {
                    let slot = if an.is_empty() {
                        0
                    } else {
                        let as_ = self.intern(an);
                        self.attrs
                            .iter()
                            .position(|&a| a == as_)
                            .map_or(0, |i| i + 1)
                    };
                    args[1] = Expr::Lit(Val::Int(((ki as i64) << 8) | slot as i64).one());
                }
            }
        }
        if let Some(e) = named.iter_mut().find(|(k, _)| *k == Sym::inline("without"))
            && let Expr::Lit(vs) = &e.1
            && let Some(&Val::Str(ws)) = vs.first()
            && let Some(pos) = self.attrs.iter().position(|&a| a == ws)
        {
            e.1 = Expr::Lit(Val::Int(pos as i64).one());
        }
    }

    fn parse_expr(&mut self, pair: Pair<'_, Rule>) -> Expr {
        let pipes = pair
            .into_inner()
            .filter(|child| child.as_rule() == Rule::pipe)
            .map(|pipe| {
                let mut inner = pipe.into_inner();
                let init = self.parse_atom(inner.next().expect("atom"));
                inner.fold(init, |acc, call_pair| self.parse_call(call_pair, Some(acc)))
            })
            .collect();
        one_or(pipes, Expr::Or)
    }

    fn parse_cases(
        &mut self,
        map: &serde_json::Map<String, JsonValue>,
    ) -> Result<Vec<Case>, String> {
        map.iter()
            .map(|(pattern, body)| {
                Ok(Case {
                    term: self.parse_pattern(pattern)?,
                    body: self.parse_value(as_str(body))?,
                })
            })
            .collect()
    }
}

fn as_str(val: &JsonValue) -> &str {
    val.as_str().unwrap_or("")
}

fn as_list(val: &JsonValue) -> Vec<&JsonValue> {
    match val {
        JsonValue::Array(list) => list.iter().collect(),
        JsonValue::String(_) => vec![val],
        _ => Vec::new(),
    }
}

fn as_map(val: &JsonValue) -> impl Iterator<Item = (&String, &JsonValue)> {
    val.as_object().into_iter().flatten()
}

fn as_strings(val: &JsonValue) -> Vec<String> {
    as_list(val)
        .into_iter()
        .map(|item| as_str(item).to_owned())
        .collect()
}

fn as_symbols(val: &JsonValue, ctx: &mut ParserCtx) -> Vec<Sym> {
    as_list(val)
        .into_iter()
        .map(|item| ctx.intern(as_str(item)))
        .collect()
}

fn next_pair<'s>(pair: Pair<'s, Rule>) -> Pair<'s, Rule> {
    pair.into_inner().next().expect("pair")
}

fn unquote(text: &str) -> &str {
    &text[1..text.len() - 1]
}

fn one_or<T>(mut list: Vec<T>, combine: fn(Vec<T>) -> T) -> T {
    if list.len() == 1 {
        list.pop().expect("one")
    } else {
        combine(list)
    }
}

fn parse_yaml(name: &str, text: &str) -> Result<JsonValue, String> {
    fn flatten(val: &mut JsonValue) {
        match val {
            JsonValue::Array(list) => list.iter_mut().for_each(flatten),
            JsonValue::Object(map) => map.values_mut().for_each(flatten),
            JsonValue::String(_) => {}
            JsonValue::Null => *val = "none".into(),
            other => *other = other.to_string().into(),
        }
    }
    let mut value: JsonValue =
        serde_saphyr::from_str(text).map_err(|err| format!("{name}: {err}"))?;
    flatten(&mut value);
    Ok(value)
}

fn compute_program_hash(
    pipeline: &str,
    modules: &[(String, String)],
    scopes: &[(String, Vec<String>)],
) -> [u8; 16] {
    let mut buf = Vec::with_capacity(pipeline.len() + 256);
    buf.extend_from_slice(pipeline.as_bytes());
    buf.push(0);
    for (path, text) in modules {
        buf.extend_from_slice(path.as_bytes());
        buf.push(0);
        buf.extend_from_slice(text.as_bytes());
        buf.push(0);
    }
    for (scope, sees) in scopes {
        buf.extend_from_slice(scope.as_bytes());
        buf.push(0);
        for seen in sees {
            buf.extend_from_slice(seen.as_bytes());
            buf.push(0);
        }
    }
    XxHash3_128::oneshot(&buf).to_le_bytes()
}

pub struct LoadedPlan {
    pub program: Program,
    pub variants: CompiledVariants,
    pub settings: Vec<FxHashMap<String, Vec<Vec<String>>>>,
    pub sets: FxHashMap<String, Sym>,
}

struct ParsedModule {
    name: String,
    applies: Option<Vec<String>>,
    when: Vec<Elem>,
    imports: Vec<String>,
    yaml: JsonValue,
}

struct CompileEnv<'a> {
    lists: &'a FxHashMap<&'a str, &'a JsonValue>,
    scope: &'a Scope,
    defines: &'a [Define],
}

enum NamedEntry<'a> {
    Define { id: u32, is_override: bool },
    RuleList(&'a JsonValue),
}

pub fn load_plan(
    pipeline: &str,
    modules: &[(String, String)],
    scopes: &[(String, Vec<String>)],
) -> Result<LoadedPlan, String> {
    let mut ctx = ParserCtx::new();
    let pipeline_yaml = parse_yaml("pipeline.yaml", pipeline)?;
    ctx.edges = pipeline_yaml
        .get("edges")
        .map(|v| as_symbols(v, &mut ctx))
        .unwrap_or_default();
    ctx.attrs = pipeline_yaml
        .get("edge_attributes")
        .map(|v| as_symbols(v, &mut ctx))
        .unwrap_or_default();
    ctx.scope_kinds = pipeline_yaml
        .get("scopes")
        .map(|v| as_symbols(v, &mut ctx))
        .unwrap_or_default()
        .into_iter()
        .map(Val::Str)
        .collect();
    ctx.mount_kind = ctx.intern(
        pipeline_yaml
            .pointer("/modules/core/kinds/mount")
            .map_or("", as_str),
    );
    let mut phase_orders: Vec<bool> = Vec::new();
    let phases: Vec<Phase> = pipeline_yaml
        .get("phases")
        .map(as_list)
        .unwrap_or_default()
        .into_iter()
        .map(|phase_val| {
            let walks = phase_val
                .get("walks")
                .map(|v| as_symbols(v, &mut ctx))
                .unwrap_or_default();
            let reads = phase_val
                .get("reads")
                .map(|v| as_symbols(v, &mut ctx))
                .unwrap_or_default();
            phase_orders.push(
                phase_val
                    .get("order")
                    .is_some_and(|order| as_str(order) == "bottom_up"),
            );
            let budget = phase_val.get("budget");
            Phase {
                name: phase_val.get("name").map_or("", as_str).to_owned(),
                exclusive: !reads.iter().any(|read| walks.contains(read)),
                walks,
                local: false,
                max_stage: 0,
                budget_label: budget
                    .and_then(|b| b.get("label"))
                    .map_or("", as_str)
                    .to_owned(),
                tree_budget: budget
                    .and_then(|b| b.get("tree"))
                    .map_or("", as_str)
                    .to_owned(),
                scope_budget: budget
                    .and_then(|b| b.get("scope"))
                    .map_or("", as_str)
                    .to_owned(),
            }
        })
        .collect();

    let mut mods = Vec::new();
    for (path, text) in modules {
        let yaml = parse_yaml(path, text)?;
        let when = yaml
            .pointer("/module/applies/when")
            .map(as_strings)
            .unwrap_or_default()
            .iter()
            .map(|src| ctx.parse_pattern(src))
            .collect::<Result<_, _>>()?;
        let applies = match yaml.pointer("/module/applies") {
            Some(JsonValue::String(text)) if text == "all" => Some(Vec::new()),
            Some(node) => node.get("scope").map(as_strings),
            None => None,
        };
        mods.push(ParsedModule {
            name: yaml.pointer("/module/name").map_or("", as_str).to_owned(),
            applies,
            when,
            imports: yaml
                .pointer("/module/imports")
                .map(as_strings)
                .unwrap_or_default(),
            yaml,
        });
    }

    let root = ctx.root;
    let mut defines = Vec::new();
    let mut named_by_mod: Vec<Vec<(String, NamedEntry<'_>)>> = Vec::new();
    for module in &mods {
        let mut entries = Vec::new();
        for (sig_src, body_val) in module.yaml.get("define").into_iter().flat_map(as_map) {
            let mut is_override = false;
            let mut name = String::new();
            let mut params = Vec::new();
            for part in ctx.parse_rule(Rule::sig, sig_src)?.into_inner() {
                match part.as_rule() {
                    Rule::override_kw => is_override = true,
                    Rule::name => name = part.as_str().to_owned(),
                    Rule::var => params.push(ctx.tail_sym(part.as_str())),
                    _ => {}
                }
            }
            if body_val.is_array() {
                entries.push((name, NamedEntry::RuleList(body_val)));
            } else {
                let body = match body_val {
                    JsonValue::Object(case_map) => ctx.parse_cases(case_map).map(Body::Cases),
                    _ => ctx.parse_value(as_str(body_val)).map(Body::Expr),
                }
                .map_err(|err| format!("{}: {name}: {err}", module.name))?;
                let name_sym = ctx.intern(&name);
                let id = defines.len() as u32;
                entries.push((name, NamedEntry::Define { id, is_override }));
                defines.push(Define {
                    name_sym,
                    params,
                    body,
                });
            }
        }
        named_by_mod.push(entries);
    }

    let mut compiled: FxHashMap<usize, Arc<Vec<Case>>> = FxHashMap::default();
    let mut prog_scopes = Vec::new();
    let mut passes = Vec::new();
    let mut scope_names = Vec::new();
    let mut sees_of = Vec::new();
    let mut settings = Vec::new();
    let mut variants = FxHashMap::default();

    let all_scopes: Vec<_> = std::iter::once((String::new(), Vec::new()))
        .chain(scopes.iter().cloned())
        .collect();
    let mod_applies = |mod_idx: usize, scope_name: &str| {
        mods[mod_idx]
            .applies
            .as_ref()
            .is_some_and(|list| !scope_name.is_empty() && list.iter().any(|s| s == scope_name))
    };

    for (scope_name, sees) in &all_scopes {
        let cond_mods: Vec<usize> = (0..mods.len())
            .filter(|&idx| mod_applies(idx, scope_name) && !mods[idx].when.is_empty())
            .collect();
        if !cond_mods.is_empty() {
            variants.insert(
                scope_names.len() as u32,
                cond_mods
                    .iter()
                    .map(|&idx| mods[idx].when.clone())
                    .collect(),
            );
        }
        for mask in 0..(1usize << cond_mods.len()) {
            let order = module_order(&mods, scope_name, &cond_mods, mask, &mod_applies);
            let mut scope = Scope::default();
            let mut lists: FxHashMap<&str, &JsonValue> = FxHashMap::default();
            let mut raw_data: FxHashMap<String, Vec<JsonValue>> = FxHashMap::default();

            for &mod_idx in &order {
                for (raw_key, val) in mods[mod_idx].yaml.get("data").into_iter().flat_map(as_map) {
                    let key = raw_key
                        .strip_prefix("override ")
                        .unwrap_or(raw_key)
                        .to_owned();
                    let prev = raw_data.get(&key).cloned().unwrap_or_default();
                    let mut vals = Vec::new();
                    for item in as_list(val) {
                        match as_str(item).strip_prefix('%') {
                            Some(ref_name) if ref_name.starts_with("shared.") => {
                                vals.extend(prev.iter().cloned());
                            }
                            Some(ref_name) => {
                                vals.extend(raw_data.get(ref_name).cloned().unwrap_or_default());
                            }
                            None if as_str(item) != "false" => vals.push(item.clone()),
                            None => {}
                        }
                    }
                    raw_data.insert(key, vals);
                }
                for (name, entry) in &named_by_mod[mod_idx] {
                    match entry {
                        NamedEntry::Define { id, is_override } => {
                            let sym = ctx.intern(name);
                            if let Some(prev) = scope.names.insert(sym, *id)
                                && *is_override
                            {
                                let shared_sym = ctx.intern(&format!("shared.{name}"));
                                scope.names.insert(shared_sym, prev);
                            }
                        }
                        NamedEntry::RuleList(yaml_val) => {
                            lists.insert(name.as_str(), yaml_val);
                        }
                    }
                }
            }

            let scope_settings: FxHashMap<String, Vec<Vec<String>>> = raw_data
                .iter()
                .map(|(key, values)| {
                    let sym_vals: Vals = values
                        .iter()
                        .map(|item| ctx.val_sym(as_str(item)))
                        .collect();
                    scope.data.insert(ctx.intern(key), sym_vals);
                    (key.clone(), values.iter().map(as_strings).collect())
                })
                .collect();

            let compile_env = CompileEnv {
                lists: &lists,
                scope: &scope,
                defines: &defines,
            };
            let mut per_phase = Vec::new();
            for (phase_idx, phase) in phases.iter().enumerate() {
                let mut scheduled = Vec::new();
                for &mod_idx in &order {
                    let Some(phase_passes) = mods[mod_idx]
                        .yaml
                        .get("phases")
                        .and_then(|map| map.get(&phase.name))
                    else {
                        continue;
                    };
                    for pass_val in as_list(phase_passes).iter().flat_map(|item| match item {
                        JsonValue::String(name) => lists
                            .get(name.as_str())
                            .map_or_else(Vec::new, |val| as_list(val)),
                        _ => vec![*item],
                    }) {
                        let mut groups = Vec::new();
                        for rule in pass_val.get("rules").map(as_list).unwrap_or_default() {
                            collect_rules(
                                rule,
                                &compile_env,
                                &mut compiled,
                                &mut ctx,
                                &mut groups,
                                0,
                            )?;
                        }
                        let field = |key: &str| pass_val.get(key).map(|v| as_str(v).to_owned());
                        let (by_kind, any_kind) = build_kind_table(&groups, root, &scope.data);
                        let kind_mask =
                            by_kind.keys().fold(0u32, |acc, &kind| acc | kind_bit(kind));
                        scheduled.push((
                            RawPass {
                                name: field("name").unwrap_or_default(),
                                repeat: field("repeat").is_some_and(|v| v == "true"),
                                mounted: field("mounted").is_some_and(|v| v == "true"),
                                bottom_up: phase_orders[phase_idx],
                                groups,
                                by_kind,
                                any_kind,
                                kind_mask,
                            },
                            field("before"),
                            field("after"),
                        ));
                    }
                }
                per_phase.push(arrange_passes(scheduled));
            }
            passes.push(per_phase);
            prog_scopes.push(scope);
            scope_names.push(scope_name.clone());
            sees_of.push(sees.clone());
            settings.push(scope_settings);
        }
    }

    for (idx, sees) in sees_of.iter().enumerate() {
        prog_scopes[idx].sees = (0..scope_names.len())
            .filter(|&other| idx * other == 0 || other == idx || sees.contains(&scope_names[other]))
            .map(|other| other as u32)
            .collect();
    }

    let mut bits: Vec<Sym> = ctx
        .tags
        .iter()
        .filter_map(|(&sym, &is_bool)| (is_bool && sym != NAMED && sym != LABELLED).then_some(sym))
        .collect();
    bits.sort_by_key(|&sym| ctx.resolve_owned(sym));
    if bits.len() > 29 {
        let names: Vec<String> = bits.iter().map(|&sym| ctx.resolve_owned(sym)).collect();
        return Err(format!(
            "too many boolean tags ({} > 29): {}",
            bits.len(),
            names.join(", ")
        ));
    }

    let sets: FxHashMap<String, Sym> = pipeline_yaml
        .get("tree_sets")
        .into_iter()
        .flat_map(as_map)
        .map(|(name, role)| (as_str(role).to_owned(), ctx.intern(name)))
        .collect();

    let program_hash = compute_program_hash(pipeline, modules, scopes);
    let fe = FrontendPlan {
        long_strings: ctx.long_strings.into_iter().collect(),
        bits: bits.into(),
        defines,
        scopes: prog_scopes,
        root,
        phases,
        passes,
        scope_names,
        variants,
        program_hash,
    };
    let (program, compiled_variants) = compile(&fe);

    Ok(LoadedPlan {
        program,
        variants: compiled_variants,
        settings,
        sets,
    })
}

fn module_order(
    mods: &[ParsedModule],
    scope_name: &str,
    cond_mods: &[usize],
    mask: usize,
    applies: &impl Fn(usize, &str) -> bool,
) -> Vec<usize> {
    let mut order: Vec<usize> = (0..mods.len())
        .filter(|&idx| mods[idx].applies.as_ref().is_some_and(Vec::is_empty))
        .collect();
    let lang_mods: Vec<usize> = (0..mods.len())
        .filter(|&idx| {
            applies(idx, scope_name)
                && cond_mods
                    .iter()
                    .position(|&cond| cond == idx)
                    .is_none_or(|bit| (mask >> bit) & 1 == 1)
        })
        .collect();
    let mut stack: Vec<String> = lang_mods
        .iter()
        .flat_map(|&idx| mods[idx].imports.clone())
        .collect();
    let mut shared = Vec::new();
    while let Some(name) = stack.pop() {
        if let Some(idx) = mods.iter().position(|module| module.name == name)
            && !shared.contains(&idx)
            && !lang_mods.contains(&idx)
        {
            shared.push(idx);
            stack.extend(mods[idx].imports.iter().rev().cloned());
        }
    }
    shared.sort();
    order.extend(shared);
    order.extend(lang_mods);
    order
}

type KindTable = (FxHashMap<Sym, Vec<(u16, u16)>>, Vec<(u16, u16)>);

fn build_kind_table(
    groups: &[Arc<Vec<Case>>],
    root: Sym,
    data: &FxHashMap<Sym, Vals>,
) -> KindTable {
    let cases: Vec<_> = groups
        .iter()
        .enumerate()
        .flat_map(|(group_idx, list)| {
            list.iter().enumerate().map(move |(case_idx, case)| {
                (
                    (group_idx as u16, case_idx as u16),
                    root_path(&case.term, root, data).1,
                )
            })
        })
        .collect();
    let pick = |wanted: Option<Sym>| {
        cases
            .iter()
            .filter(|(_, kinds)| {
                kinds
                    .as_ref()
                    .is_none_or(|list| wanted.is_some_and(|k| list.contains(&k)))
            })
            .map(|entry| entry.0)
            .collect()
    };
    let all_kinds: FxHashSet<Sym> = cases
        .iter()
        .flat_map(|entry| entry.1.iter().flatten().copied())
        .collect();
    (
        all_kinds
            .into_iter()
            .map(|kind| (kind, pick(Some(kind))))
            .collect(),
        pick(None),
    )
}

fn collect_rules(
    rule: &JsonValue,
    env: &CompileEnv<'_>,
    compiled: &mut FxHashMap<usize, Arc<Vec<Case>>>,
    ctx: &mut ParserCtx,
    out: &mut Vec<Arc<Vec<Case>>>,
    depth: usize,
) -> Result<(), String> {
    if depth > 16 {
        return Ok(());
    }
    match rule {
        JsonValue::Object(_) if let Some(inner_rules) = rule.get("rules") => {
            let mut nested = Vec::new();
            collect_rules(inner_rules, env, compiled, ctx, &mut nested, depth + 1)?;
            out.push(Arc::new(
                nested
                    .iter()
                    .flat_map(|group| group.iter().cloned())
                    .collect(),
            ));
        }
        JsonValue::Object(map) => {
            let key = rule as *const JsonValue as usize;
            let cases = if let Some(existing) = compiled.get(&key) {
                existing.clone()
            } else {
                let parsed = Arc::new(ctx.parse_cases(map)?);
                compiled.insert(key, parsed.clone());
                parsed
            };
            out.push(cases);
        }
        JsonValue::String(name) => {
            if let Some(list_val) = env.lists.get(name.as_str()) {
                collect_rules(list_val, env, compiled, ctx, out, depth + 1)?;
            } else if let Some(&def_idx) = env.scope.names.get(&ctx.intern(name))
                && let Body::Cases(cases) = &env.defines[def_idx as usize].body
            {
                out.push(Arc::new(cases.clone()));
            }
        }
        JsonValue::Array(list) => {
            for item in list {
                collect_rules(item, env, compiled, ctx, out, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn arrange_passes(list: Vec<(RawPass, Option<String>, Option<String>)>) -> Vec<RawPass> {
    let n = list.len();
    let mut adj = vec![Vec::new(); n];
    let mut indeg = vec![0usize; n];
    let mut constrained = vec![false; n];
    let mut add_edge = |from: usize, to: usize| {
        if from != to && !adj[from].contains(&to) {
            adj[from].push(to);
            indeg[to] += 1;
        }
    };

    for (idx, (_, before, after)) in list.iter().enumerate() {
        for (target, is_after) in [(before.as_deref(), false), (after.as_deref(), true)] {
            let Some(target_name) = target.filter(|name| !name.is_empty()) else {
                continue;
            };
            for (other, entry) in list.iter().enumerate() {
                if other != idx && entry.0.name == target_name {
                    if is_after {
                        add_edge(other, idx);
                    } else {
                        add_edge(idx, other);
                    }
                    constrained[idx] = true;
                }
            }
        }
    }

    let mut prev = None;
    for (idx, &is_constrained) in constrained.iter().enumerate() {
        if !is_constrained {
            if let Some(prev_idx) = prev {
                add_edge(prev_idx, idx);
            }
            prev = Some(idx);
        }
    }

    let mut ready: BinaryHeap<Reverse<usize>> = indeg
        .iter()
        .enumerate()
        .filter_map(|(idx, &deg)| (deg == 0).then_some(Reverse(idx)))
        .collect();
    let mut order = Vec::with_capacity(n);
    let mut placed = vec![false; n];
    while let Some(Reverse(idx)) = ready.pop() {
        placed[idx] = true;
        order.push(idx);
        for &next in &adj[idx] {
            indeg[next] -= 1;
            if indeg[next] == 0 {
                ready.push(Reverse(next));
            }
        }
    }
    for (idx, &is_placed) in placed.iter().enumerate() {
        if !is_placed {
            order.push(idx);
        }
    }

    let mut slots: Vec<Option<RawPass>> = list.into_iter().map(|entry| Some(entry.0)).collect();
    order
        .into_iter()
        .map(|idx| slots[idx].take().expect("pass"))
        .collect()
}

fn is_cheap_key(expr: &Expr) -> bool {
    match expr {
        Expr::Lit(_) | Expr::Var(_) => true,
        Expr::Call(c) if c.named.is_empty() => {
            ((c.f == Sym::inline("text") && c.args.len() == 1)
                || (c.f == Sym::inline("child") && c.args.len() == 2))
                && c.args
                    .iter()
                    .all(|a| matches!(a, Expr::Lit(_) | Expr::Var(_)))
        }
        _ => false,
    }
}
