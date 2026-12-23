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

struct ParserCtx {
    long_strings: FxHashMap<Sym, Box<str>>,
    tags: FxHashMap<Sym, bool>,
    root: Sym,
    edges: Vec<Sym>,
    attrs: Vec<Sym>,
    scope_kinds: Vec<Sym>,
    mount_kind: Sym,
}

impl ParserCtx {
    fn new() -> Self {
        let mut ctx = Self {
            long_strings: FxHashMap::default(),
            tags: FxHashMap::default(),
            root: Sym::EMPTY,
            edges: Vec::new(),
            attrs: Vec::new(),
            scope_kinds: Vec::new(),
            mount_kind: Sym::EMPTY,
        };
        ctx.root = ctx.intern("ROOT");
        ctx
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
        sym.decode_inline().map_or_else(
            || {
                self.long_strings
                    .get(&sym)
                    .map(|s| s.to_string())
                    .unwrap_or_default()
            },
            |i| i.as_str().to_owned(),
        )
    }

    fn parse_rule<'s>(&mut self, rule: Rule, src: &'s str) -> Result<Pair<'s, Rule>, String> {
        let pair = Rules::parse(rule, src)
            .map_err(|e| format!("{rule:?} {src:?}: {e}"))?
            .next()
            .expect("pair");
        for tag in pair
            .clone()
            .into_inner()
            .flatten()
            .filter(|n| n.as_rule() == Rule::tag)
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
            .filter(|p| p.as_rule() == Rule::item)
            .map(|p| self.parse_item(p).elem)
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
            .map(|np| {
                let mut inner = np.into_inner();
                let (mut neg, mut heads) = (false, Vec::new());
                for head in inner.next().expect("head").into_inner() {
                    match (head.as_rule(), head.as_str()) {
                        (Rule::neg, _) => neg = true,
                        (Rule::data, t) => heads.push(Head::Data(self.tail_sym(t))),
                        (Rule::var, t) => heads.push(Head::Hole(self.sigil(t))),
                        (Rule::string, t) => heads.push(Head::Kind(self.intern(unquote(t)))),
                        (_, "_") => heads.push(Head::Any),
                        (_, k) => heads.push(Head::Kind(self.intern(k))),
                    }
                }
                if neg {
                    heads = vec![Head::Not(heads)];
                } else if heads.iter().all(|h| matches!(h, Head::Any)) {
                    heads = vec![Head::Any];
                }
                Elem::Node(heads, inner.map(|p| self.parse_item(p)).collect())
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
                    }
                }
                Rule::field => {
                    let mut fi = child.into_inner();
                    out.field = Some(self.intern(fi.next().expect("name").as_str()));
                    for entry in fi {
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
            Rule::regex => Text::Regex(self.intern(&unquote(pair.as_str()).replace("\\/", "/"))),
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
                Elem::Tag(key, inner.next().map(|n| self.parse_text(n)))
            }
            Rule::hole => {
                let mut inner = pair.into_inner();
                let expr = self.parse_expr(inner.next().expect("expr"));
                Elem::Hole(
                    expr,
                    inner.next().map(|rk| self.intern(next_pair(rk).as_str())),
                )
            }
            Rule::extend => {
                let mut inner = pair.into_inner();
                let name = self.intern(unquote(inner.next().expect("open").as_str()));
                Elem::Extend(name, inner.map(|p| self.parse_item(p)).collect())
            }
            Rule::capture => {
                let mut inner = pair.into_inner();
                let name = self.tail_sym(inner.next().expect("var").as_str());
                let (mut test, mut rekind) = (None, None);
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
                Expr::Lambda(
                    vec![param],
                    Arc::new(self.parse_expr(inner.next().expect("body"))),
                )
            }
            Rule::call => self.parse_call(pair, None),
            Rule::term | Rule::hole | Rule::extend => Expr::Term(Arc::new(self.parse_elem(pair))),
            Rule::var | Rule::data => self.sigil(pair.as_str()),
            Rule::string => Expr::Lit(self.val_sym(unquote(pair.as_str())).one()),
            Rule::number => Expr::Lit(Val::Int(pair.as_str().parse().unwrap_or(0)).one()),
            Rule::literal if pair.as_str() == "none" => Expr::None,
            Rule::literal if pair.as_str() == "false" => Expr::Lit(Default::default()),
            _ => Expr::Lit(self.val_sym(pair.as_str()).one()),
        }
    }

    fn parse_call(&mut self, pair: Pair<'_, Rule>, first: Option<Expr>) -> Expr {
        let mut inner = pair.into_inner();
        let func_name = inner.next().expect("path").as_str();
        let func_sym = self.intern(func_name);
        let (mut args, mut named): (Vec<Expr>, Vec<(Sym, Expr)>) =
            (first.into_iter().collect(), Vec::new());
        for arg in inner.next().into_iter().flat_map(|list| list.into_inner()) {
            if arg.as_rule() == Rule::named {
                let mut pi = arg.into_inner();
                let name = self.intern(pi.next().expect("name").as_str());
                let val = pi.next().expect("val");
                let t = val.as_str().trim();
                let bare = t.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    && !matches!(t, "none" | "true" | "false" | "opaque")
                    && !t.chars().all(|c| c.is_ascii_digit());
                named.push((
                    name,
                    if bare {
                        Expr::Lit(self.val_sym(t).one())
                    } else {
                        self.parse_expr(val)
                    },
                ));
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
                let v = it.next().unwrap_or_else(empty);
                return match it.next().unwrap_or_else(empty) {
                    Expr::Lambda(ps, b) => {
                        Expr::With(Box::new(v), ps.first().copied(), Box::new((*b).clone()))
                    }
                    other => Expr::With(Box::new(v), None, Box::new(other)),
                };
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
                    let expr = named.iter().position(|(k, _)| *k == attr_sym).map_or_else(
                        || Expr::Lit(Val::Str(Sym::EMPTY).one()),
                        |p| named.remove(p).1,
                    );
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
            "parse" => args.push(Expr::Lit(Val::Str(self.mount_kind).one())),
            _ => {}
        }
        Expr::Call(Arc::new(Call { f, args, named }))
    }

    fn desugar_reach(&mut self, args: &mut [Expr], named: &mut [(Sym, Expr)]) {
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
            if let Some(e) = named.iter_mut().find(|(k, _)| *k == Sym::inline("by")) {
                let inner = std::mem::replace(&mut e.1, Expr::Lit(Vals::new()));
                e.1 = Expr::Lambda(by_params, Arc::new(inner));
            }
            return;
        }
        if let Some(Expr::Lit(vs)) = args.get(1)
            && let Some(&Val::Str(sym)) = vs.first()
        {
            let s = self.resolve_owned(sym);
            if !matches!(s.as_str(), "scope" | "parent" | "child") {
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
            .filter(|c| c.as_rule() == Rule::pipe)
            .map(|pipe| {
                let mut inner = pipe.into_inner();
                let init = self.parse_atom(inner.next().expect("atom"));
                inner.fold(init, |acc, cp| self.parse_call(cp, Some(acc)))
            })
            .collect();
        one_or(pipes, Expr::Or)
    }

    fn parse_cases(
        &mut self,
        map: &serde_json::Map<String, JsonValue>,
    ) -> Result<Vec<Case>, String> {
        map.iter()
            .map(|(p, b)| {
                Ok(Case {
                    term: self.parse_pattern(p)?,
                    body: self.parse_value(as_str(b))?,
                })
            })
            .collect()
    }
}

fn as_str(v: &JsonValue) -> &str {
    v.as_str().unwrap_or("")
}
fn as_list(v: &JsonValue) -> Vec<&JsonValue> {
    match v {
        JsonValue::Array(l) => l.iter().collect(),
        JsonValue::String(_) => vec![v],
        _ => Vec::new(),
    }
}
fn as_map(v: &JsonValue) -> impl Iterator<Item = (&String, &JsonValue)> {
    v.as_object().into_iter().flatten()
}
fn as_strings(v: &JsonValue) -> Vec<String> {
    as_list(v)
        .into_iter()
        .map(|i| as_str(i).to_owned())
        .collect()
}
fn as_symbols(v: &JsonValue, ctx: &mut ParserCtx) -> Vec<Sym> {
    as_list(v)
        .into_iter()
        .map(|i| ctx.intern(as_str(i)))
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
    fn flatten(v: &mut JsonValue) {
        match v {
            JsonValue::Array(l) => l.iter_mut().for_each(flatten),
            JsonValue::Object(m) => m.values_mut().for_each(flatten),
            JsonValue::String(_) => {}
            JsonValue::Null => *v = "none".into(),
            other => *other = other.to_string().into(),
        }
    }
    let mut value: JsonValue = serde_saphyr::from_str(text).map_err(|e| format!("{name}: {e}"))?;
    flatten(&mut value);
    Ok(value)
}

fn compute_program_hash(
    pipeline: &str,
    modules: &[(String, String)],
    scopes: &[(String, Vec<String>)],
) -> [u8; 16] {
    let mut buf = Vec::with_capacity(pipeline.len() + 256);
    let mut push = |s: &str| {
        buf.extend_from_slice(s.as_bytes());
        buf.push(0);
    };
    push(pipeline);
    for (p, t) in modules {
        push(p);
        push(t);
    }
    for (s, sees) in scopes {
        push(s);
        for x in sees {
            push(x);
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
        .unwrap_or_default();
    ctx.mount_kind = ctx.intern(
        pipeline_yaml
            .pointer("/modules/core/kinds/mount")
            .map_or("", as_str),
    );
    let mut phase_orders = Vec::new();
    let phases: Vec<Phase> = pipeline_yaml
        .get("phases")
        .map(as_list)
        .unwrap_or_default()
        .into_iter()
        .map(|pv| {
            let walks = pv
                .get("walks")
                .map(|v| as_symbols(v, &mut ctx))
                .unwrap_or_default();
            let reads = pv
                .get("reads")
                .map(|v| as_symbols(v, &mut ctx))
                .unwrap_or_default();
            phase_orders.push(pv.get("order").is_some_and(|o| as_str(o) == "bottom_up"));
            let b = pv.get("budget");
            let bget = |k: &str| b.and_then(|m| m.get(k)).map_or("", as_str).to_owned();
            Phase {
                name: pv.get("name").map_or("", as_str).to_owned(),
                exclusive: !reads.iter().any(|r| walks.contains(r)),
                walks,
                local: false,
                max_stage: 0,
                tree_budget: bget("tree"),
                scope_budget: bget("scope"),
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
            .map(|s| ctx.parse_pattern(s))
            .collect::<Result<_, _>>()?;
        let applies = match yaml.pointer("/module/applies") {
            Some(JsonValue::String(t)) if t == "all" => Some(Vec::new()),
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
    let (mut defines, mut named_by_mod) = (Vec::new(), Vec::new());
    for module in &mods {
        let mut entries = Vec::new();
        for (sig_src, body_val) in module.yaml.get("define").into_iter().flat_map(as_map) {
            let (mut is_override, mut name, mut params) = (false, String::new(), Vec::new());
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
                    JsonValue::Object(cm) => ctx.parse_cases(cm).map(Body::Cases),
                    _ => ctx.parse_value(as_str(body_val)).map(Body::Expr),
                }
                .map_err(|e| format!("{}: {name}: {e}", module.name))?;
                let id = defines.len() as u32;
                let name_sym = ctx.intern(&name);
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

    let (
        mut compiled,
        mut prog_scopes,
        mut passes,
        mut scope_names,
        mut sees_of,
        mut settings,
        mut variants,
    ) = (
        FxHashMap::default(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        FxHashMap::default(),
    );
    let all_scopes: Vec<_> = std::iter::once((String::new(), Vec::new()))
        .chain(scopes.iter().cloned())
        .collect();
    let mod_applies = |mi: usize, sn: &str| {
        mods[mi]
            .applies
            .as_ref()
            .is_some_and(|l| !sn.is_empty() && l.iter().any(|s| s == sn))
    };

    for (scope_name, sees) in &all_scopes {
        let cond_mods: Vec<usize> = (0..mods.len())
            .filter(|&i| mod_applies(i, scope_name) && !mods[i].when.is_empty())
            .collect();
        if !cond_mods.is_empty() {
            variants.insert(
                scope_names.len() as u32,
                cond_mods.iter().map(|&i| mods[i].when.clone()).collect(),
            );
        }
        for mask in 0..(1usize << cond_mods.len()) {
            let order = module_order(&mods, scope_name, &cond_mods, mask, &mod_applies);
            let (mut scope, mut lists, mut raw_data): (
                Scope,
                FxHashMap<&str, &JsonValue>,
                FxHashMap<String, Vec<JsonValue>>,
            ) = (Scope::default(), FxHashMap::default(), FxHashMap::default());
            for &mi in &order {
                for (rk, val) in mods[mi].yaml.get("data").into_iter().flat_map(as_map) {
                    let key = rk.strip_prefix("override ").unwrap_or(rk).to_owned();
                    let prev = raw_data.get(&key).cloned().unwrap_or_default();
                    let mut vals = Vec::new();
                    for item in as_list(val) {
                        match as_str(item).strip_prefix('%') {
                            Some(r) if r.starts_with("shared.") => {
                                vals.extend(prev.iter().cloned())
                            }
                            Some(r) => vals.extend(raw_data.get(r).cloned().unwrap_or_default()),
                            None if as_str(item) != "false" => vals.push(item.clone()),
                            None => {}
                        }
                    }
                    raw_data.insert(key, vals);
                }
                for (name, entry) in &named_by_mod[mi] {
                    match entry {
                        NamedEntry::Define { id, is_override } => {
                            let sym = ctx.intern(name);
                            if let Some(prev) = scope.names.insert(sym, *id)
                                && *is_override
                            {
                                let shared = ctx.intern(&format!("shared.{name}"));
                                scope.names.insert(shared, prev);
                            }
                        }
                        NamedEntry::RuleList(yv) => {
                            lists.insert(name.as_str(), yv);
                        }
                    }
                }
            }
            let scope_settings = raw_data
                .iter()
                .map(|(k, vs)| {
                    scope.data.insert(
                        ctx.intern(k),
                        vs.iter().map(|i| ctx.val_sym(as_str(i))).collect(),
                    );
                    (k.clone(), vs.iter().map(as_strings).collect())
                })
                .collect();
            let env = CompileEnv {
                lists: &lists,
                scope: &scope,
                defines: &defines,
            };
            let mut per_phase = Vec::new();
            for (pi, phase) in phases.iter().enumerate() {
                let mut scheduled = Vec::new();
                for &mi in &order {
                    let Some(pp) = mods[mi].yaml.get("phases").and_then(|m| m.get(&phase.name))
                    else {
                        continue;
                    };
                    for pv in as_list(pp).iter().flat_map(|i| match i {
                        JsonValue::String(n) => {
                            lists.get(n.as_str()).map_or_else(Vec::new, |v| as_list(v))
                        }
                        _ => vec![*i],
                    }) {
                        let mut groups = Vec::new();
                        for rule in pv.get("rules").map(as_list).unwrap_or_default() {
                            collect_rules(rule, &env, &mut compiled, &mut ctx, &mut groups, 0)?;
                        }
                        let field = |k: &str| pv.get(k).map(|v| as_str(v).to_owned());
                        let (by_kind, any_kind) = build_kind_table(&groups, root, &scope.data);
                        let kind_mask = by_kind.keys().fold(0u32, |a, &k| a | kind_bit(k));
                        scheduled.push((
                            RawPass {
                                name: field("name").unwrap_or_default(),
                                repeat: field("repeat").is_some_and(|v| v == "true"),
                                mounted: field("mounted").is_some_and(|v| v == "true"),
                                bottom_up: phase_orders[pi],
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
            .filter(|&o| idx * o == 0 || o == idx || sees.contains(&scope_names[o]))
            .map(|o| o as u32)
            .collect();
    }

    let mut bits: Vec<Sym> = ctx
        .tags
        .iter()
        .filter_map(|(&s, &b)| (b && s != NAMED && s != LABELLED).then_some(s))
        .collect();
    bits.sort_by_key(|&s| ctx.resolve_owned(s));
    if bits.len() > 29 {
        let names: Vec<_> = bits.iter().map(|&s| ctx.resolve_owned(s)).collect();
        return Err(format!(
            "too many boolean tags ({} > 29): {}",
            bits.len(),
            names.join(", ")
        ));
    }
    let sets = pipeline_yaml
        .get("tree_sets")
        .into_iter()
        .flat_map(as_map)
        .map(|(n, r)| (as_str(r).to_owned(), ctx.intern(n)))
        .collect();
    let fe = FrontendPlan {
        long_strings: ctx.long_strings.into_iter().collect(),
        bits: bits.into(),
        scope_kinds: ctx.scope_kinds,
        defines,
        scopes: prog_scopes,
        root,
        phases,
        passes,
        scope_names,
        variants,
        program_hash: compute_program_hash(pipeline, modules, scopes),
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
        .filter(|&i| mods[i].applies.as_ref().is_some_and(Vec::is_empty))
        .collect();
    let lang_mods: Vec<usize> = (0..mods.len())
        .filter(|&i| {
            applies(i, scope_name)
                && cond_mods
                    .iter()
                    .position(|&c| c == i)
                    .is_none_or(|b| (mask >> b) & 1 == 1)
        })
        .collect();
    let mut stack: Vec<String> = lang_mods
        .iter()
        .flat_map(|&i| mods[i].imports.clone())
        .collect();
    let mut shared = Vec::new();
    while let Some(name) = stack.pop() {
        if let Some(i) = mods.iter().position(|m| m.name == name)
            && !shared.contains(&i)
            && !lang_mods.contains(&i)
        {
            shared.push(i);
            stack.extend(mods[i].imports.iter().rev().cloned());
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
        .flat_map(|(gi, list)| {
            list.iter()
                .enumerate()
                .map(move |(ci, c)| ((gi as u16, ci as u16), root_path(&c.term, root, data).1))
        })
        .collect();
    let pick = |wanted: Option<Sym>| -> Vec<_> {
        cases
            .iter()
            .filter(|(_, ks)| {
                ks.as_ref()
                    .is_none_or(|l| wanted.is_some_and(|k| l.contains(&k)))
            })
            .map(|e| e.0)
            .collect()
    };
    let all_kinds: FxHashSet<Sym> = cases
        .iter()
        .flat_map(|e| e.1.iter().flatten().copied())
        .collect();
    (
        all_kinds.into_iter().map(|k| (k, pick(Some(k)))).collect(),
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
        JsonValue::Object(_) if let Some(inner) = rule.get("rules") => {
            let mut nested = Vec::new();
            collect_rules(inner, env, compiled, ctx, &mut nested, depth + 1)?;
            out.push(Arc::new(
                nested.iter().flat_map(|g| g.iter().cloned()).collect(),
            ));
        }
        JsonValue::Object(map) => {
            let key = rule as *const JsonValue as usize;
            let cases = match compiled.get(&key) {
                Some(e) => e.clone(),
                None => {
                    let p = Arc::new(ctx.parse_cases(map)?);
                    compiled.insert(key, p.clone());
                    p
                }
            };
            out.push(cases);
        }
        JsonValue::String(name) => {
            if let Some(lv) = env.lists.get(name.as_str()) {
                collect_rules(lv, env, compiled, ctx, out, depth + 1)?;
            } else if let Some(&di) = env.scope.names.get(&ctx.intern(name))
                && let Body::Cases(cases) = &env.defines[di as usize].body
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
    let (mut adj, mut indeg, mut constrained) =
        (vec![Vec::new(); n], vec![0usize; n], vec![false; n]);
    let mut add = |f: usize, t: usize| {
        if f != t && !adj[f].contains(&t) {
            adj[f].push(t);
            indeg[t] += 1;
        }
    };
    for (idx, (_, before, after)) in list.iter().enumerate() {
        for (target, is_after) in [(before.as_deref(), false), (after.as_deref(), true)] {
            let Some(tn) = target.filter(|s| !s.is_empty()) else {
                continue;
            };
            for (other, entry) in list.iter().enumerate() {
                if other != idx && entry.0.name == tn {
                    if is_after {
                        add(other, idx);
                    } else {
                        add(idx, other);
                    }
                    constrained[idx] = true;
                }
            }
        }
    }
    let mut prev = None;
    for (idx, &c) in constrained.iter().enumerate() {
        if !c {
            if let Some(p) = prev {
                add(p, idx);
            }
            prev = Some(idx);
        }
    }
    let mut ready: BinaryHeap<Reverse<usize>> = indeg
        .iter()
        .enumerate()
        .filter_map(|(i, &d)| (d == 0).then_some(Reverse(i)))
        .collect();
    let (mut order, mut placed) = (Vec::with_capacity(n), vec![false; n]);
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
    for (idx, &p) in placed.iter().enumerate() {
        if !p {
            order.push(idx);
        }
    }
    let mut slots: Vec<Option<RawPass>> = list.into_iter().map(|e| Some(e.0)).collect();
    order
        .into_iter()
        .map(|i| slots[i].take().expect("pass"))
        .collect()
}
