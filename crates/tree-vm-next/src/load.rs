use std::sync::Arc;

use pest::Parser;
use pest::iterators::Pair;
use regex::Regex;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::term::{Call, Elem, Expr, Head, Item, Quant, Text, root_path};
use crate::val::{Val, Vals, intern, kind_bit, resolve};
use crate::vm::{Body, Case, Define, Function, Native, Program, Scope};

#[derive(pest_derive::Parser)]
#[grammar = "rules.pest"]
struct Rules;

pub type Y = serde_json::Value;
type Tags = FxHashMap<u32, bool>;

trait YamlExt {
    fn s(&self) -> &str;
    fn list(&self) -> Vec<&Y>;
    fn map(&self) -> impl Iterator<Item = (&String, &Y)>;
    fn strs(&self) -> Vec<String> {
        self.list().into_iter().map(|y| y.s().to_owned()).collect()
    }
    fn syms(&self) -> Vec<u32> {
        self.list().into_iter().map(|y| intern(y.s())).collect()
    }
}

impl YamlExt for Y {
    fn s(&self) -> &str {
        self.as_str().unwrap_or("")
    }
    fn list(&self) -> Vec<&Y> {
        match self {
            Y::Array(l) => l.iter().collect(),
            Y::String(_) => vec![self],
            _ => Vec::new(),
        }
    }
    fn map(&self) -> impl Iterator<Item = (&String, &Y)> {
        self.as_object().into_iter().flatten()
    }
}

fn parse_yaml(name: &str, text: &str) -> Result<Y, String> {
    let mut v: Y = serde_saphyr::from_str(text).map_err(|e| format!("{name}: {e}"))?;
    stringify_scalars(&mut v);
    Ok(v)
}

fn stringify_scalars(v: &mut Y) {
    match v {
        Y::Array(l) => l.iter_mut().for_each(stringify_scalars),
        Y::Object(m) => m.values_mut().for_each(stringify_scalars),
        Y::String(_) => {}
        Y::Null => *v = "none".into(),
        other => *other = other.to_string().into(),
    }
}

fn parse_rule<'s>(rule: Rule, src: &'s str, tags: &mut Tags) -> Result<Pair<'s, Rule>, String> {
    let p = Rules::parse(rule, src)
        .map_err(|e| format!("{rule:?} {src:?}: {e}"))?
        .next()
        .expect("pair");
    for t in p
        .clone()
        .into_inner()
        .flatten()
        .filter(|t| t.as_rule() == Rule::tag)
    {
        let mut it = t.into_inner();
        let k = intern(&it.next().expect("key").as_str()[1..]);
        *tags.entry(k).or_insert(true) &= it.next().is_none();
    }
    Ok(p)
}

fn one_or<T>(mut v: Vec<T>, alt: fn(Vec<T>) -> T) -> T {
    if v.len() == 1 {
        v.pop().expect("one")
    } else {
        alt(v)
    }
}

fn unquote(s: &str) -> &str {
    &s[1..s.len() - 1]
}

fn parse_pattern(src: &str, tags: &mut Tags) -> Result<Elem, String> {
    let alts: Vec<Elem> = parse_rule(Rule::pattern, src, tags)?
        .into_inner()
        .filter(|x| x.as_rule() == Rule::item)
        .map(|x| parse_item(x).elem)
        .collect();
    Ok(one_or(alts, Elem::Alt))
}

fn parse_value(src: &str, tags: &mut Tags) -> Result<Expr, String> {
    let p = parse_rule(Rule::value, src, tags)?;
    Ok(parse_expr(p.into_inner().next().expect("expr")))
}

fn parse_sig(src: &str) -> Result<(bool, String, Vec<u32>), String> {
    let p = Rules::parse(Rule::sig, src)
        .map_err(|e| format!("sig {src:?}: {e}"))?
        .next()
        .expect("sig");
    let (mut ov, mut name, mut params) = (false, String::new(), Vec::new());
    for x in p.into_inner() {
        match x.as_rule() {
            Rule::override_kw => ov = true,
            Rule::name => name = x.as_str().to_owned(),
            Rule::var => params.push(intern(&x.as_str()[1..])),
            _ => {}
        }
    }
    Ok((ov, name, params))
}

fn parse_term(p: Pair<'_, Rule>) -> Elem {
    one_or(p.into_inner().map(parse_node).collect(), Elem::Alt)
}

fn parse_node(p: Pair<'_, Rule>) -> Elem {
    let mut it = p.into_inner();
    let (mut neg, mut heads) = (false, Vec::new());
    for h in it.next().expect("head").into_inner() {
        match (h.as_rule(), h.as_str()) {
            (Rule::neg, _) => neg = true,
            (Rule::data, s) => heads.push(Head::Data(intern(&s[1..]))),
            (Rule::var, s) => heads.push(Head::Hole(sigil(s))),
            (Rule::string, s) => heads.push(Head::Kind(intern(unquote(s)))),
            (_, "_") => heads.push(Head::Any),
            (_, k) => heads.push(Head::Kind(intern(k))),
        }
    }
    if neg {
        heads = vec![Head::Not(heads)];
    } else if heads.iter().all(|h| matches!(h, Head::Any)) {
        heads = vec![Head::Any];
    }
    Elem::Node(heads, it.map(parse_item).collect())
}

fn parse_item(p: Pair<'_, Rule>) -> Item {
    let mut out = Item {
        neg: false,
        field: None,
        elem: Elem::Any,
        quant: Quant::One,
    };
    for x in p.into_inner() {
        match x.as_rule() {
            Rule::neg => out.neg = true,
            Rule::quant => {
                out.quant = if x.as_str() == "?" {
                    Quant::Opt
                } else {
                    Quant::Star
                }
            }
            Rule::field => {
                let mut f = x.into_inner();
                out.field = Some(intern(f.next().expect("name").as_str()));
                for y in f {
                    if y.as_rule() == Rule::neg {
                        out.neg = true;
                    } else {
                        out.elem = parse_elem(y);
                    }
                }
            }
            _ => out.elem = parse_elem(x),
        }
    }
    out
}

fn parse_rekind(p: Option<Pair<'_, Rule>>) -> Option<u32> {
    p.map(|r| intern(r.into_inner().next().expect("kind").as_str()))
}

fn parse_text(p: Pair<'_, Rule>) -> Text {
    match p.as_rule() {
        Rule::string => Text::Lit(intern(unquote(p.as_str()))),
        Rule::regex => {
            let body = unquote(p.as_str()).replace("\\/", "/");
            Text::Re(Regex::new(&body).unwrap_or_else(|_| Regex::new("$^").expect("re")))
        }
        Rule::data | Rule::var => Text::Hole(sigil(p.as_str())),
        Rule::splice => parse_text(p.into_inner().next().expect("splice")),
        Rule::hole => Text::Hole(parse_expr(p.into_inner().next().expect("expr"))),
        _ => Text::Lit(intern(p.as_str())),
    }
}

fn parse_elem(p: Pair<'_, Rule>) -> Elem {
    match p.as_rule() {
        Rule::any => Elem::Any,
        Rule::term => parse_term(p),
        Rule::text => Elem::Text(parse_text(p.into_inner().next().expect("text"))),
        Rule::tag => {
            let mut it = p.into_inner();
            let k = intern(&it.next().expect("key").as_str()[1..]);
            Elem::Tag(k, it.next().map(parse_text))
        }
        Rule::hole => {
            let mut it = p.into_inner();
            Elem::Hole(
                parse_expr(it.next().expect("expr")),
                parse_rekind(it.next()),
            )
        }
        Rule::extend => {
            let mut it = p.into_inner();
            let open = it.next().expect("open").as_str();
            Elem::Extend(
                intern(&open[1..open.len() - 1]),
                it.map(parse_item).collect(),
            )
        }
        Rule::capture => {
            let mut it = p.into_inner();
            let name = intern(&it.next().expect("var").as_str()[1..]);
            let (mut test, mut rk) = (None, None);
            for x in it {
                match x.as_rule() {
                    Rule::term => test = Some((false, Box::new(parse_term(x)))),
                    Rule::neg_term => {
                        test = Some((
                            true,
                            Box::new(parse_term(x.into_inner().next().expect("t"))),
                        ))
                    }
                    Rule::rekind => rk = parse_rekind(Some(x)),
                    _ => {}
                }
            }
            Elem::Capture(name, test, rk)
        }
        _ => Elem::Any,
    }
}

fn sigil(s: &str) -> Expr {
    match s.split_at(1) {
        ("%", name) => Expr::Call(Arc::new(Call {
            f: intern("data"),
            args: vec![Expr::Lit(Val::sym(name).one())],
            ..Default::default()
        })),
        (_, name) => Expr::Var(intern(name)),
    }
}

fn parse_atom(p: Pair<'_, Rule>) -> Expr {
    match p.as_rule() {
        Rule::lambda => {
            let mut it = p.into_inner();
            let v = intern(&it.next().expect("var").as_str()[1..]);
            Expr::Lambda(v, Arc::new(parse_expr(it.next().expect("body"))))
        }
        Rule::call => parse_call(p, None),
        Rule::term | Rule::hole | Rule::extend => Expr::Term(Arc::new(parse_elem(p))),
        Rule::var | Rule::data => sigil(p.as_str()),
        Rule::string => Expr::Lit(Val::sym(unquote(p.as_str())).one()),
        Rule::number => Expr::Lit(Val::Int(p.as_str().parse().unwrap_or(0)).one()),
        Rule::literal if p.as_str() == "none" => Expr::Lit(Val::Stop.one()),
        Rule::literal if p.as_str() == "false" => Expr::Lit(Default::default()),
        _ => Expr::Lit(Val::sym(p.as_str()).one()),
    }
}

fn parse_call(p: Pair<'_, Rule>, first: Option<Expr>) -> Expr {
    let mut it = p.into_inner();
    let f = intern(it.next().expect("path").as_str());
    let mut args: Vec<Expr> = first.into_iter().collect();
    let (mut named, mut free) = (Vec::new(), Vec::new());
    let mut collect_vars = |pair: &Pair<'_, Rule>| {
        let all = std::iter::once(pair.clone()).chain(pair.clone().into_inner().flatten());
        free.extend(
            all.filter(|v| v.as_rule() == Rule::var)
                .map(|v| intern(&v.as_str()[1..])),
        );
    };
    if let Some(a) = it.next() {
        for x in a.into_inner() {
            match x.as_rule() {
                Rule::named => {
                    let mut n = x.into_inner();
                    let k = intern(n.next().expect("name").as_str());
                    let v = n.next().expect("val");
                    if k != intern("key") {
                        collect_vars(&v);
                    }
                    let expr = match bare_ident(&v) {
                        Some(s) => Expr::Lit(Val::sym(&s).one()),
                        None => parse_expr(v),
                    };
                    named.push((k, expr));
                }
                _ if args.is_empty() => args.push(parse_expr(x)),
                _ => {
                    collect_vars(&x);
                    args.push(parse_expr(x));
                }
            }
        }
    }
    Expr::Call(Arc::new(Call {
        f,
        args,
        named,
        free,
    }))
}

fn bare_ident(p: &Pair<'_, Rule>) -> Option<String> {
    let s = p.as_str().trim();
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
        .then(|| s.to_owned())
        .filter(|s| {
            !matches!(s.as_str(), "none" | "true" | "false" | "opaque")
                && !s.chars().all(|c| c.is_ascii_digit())
        })
}

fn parse_expr(p: Pair<'_, Rule>) -> Expr {
    let alts = p.into_inner().filter(|x| x.as_rule() == Rule::pipe);
    one_or(alts.map(parse_pipe).collect(), Expr::Or)
}

fn parse_pipe(p: Pair<'_, Rule>) -> Expr {
    let mut it = p.into_inner();
    let mut acc = parse_atom(it.next().expect("atom"));
    for c in it {
        acc = parse_call(c, Some(acc));
    }
    acc
}

fn parse_cases(
    m: &serde_json::Map<String, Y>,
    root: u32,
    tags: &mut Tags,
) -> Result<Vec<Case>, String> {
    m.iter()
        .map(|(k, v)| {
            let term = parse_pattern(k, tags)?;
            let (depth, _) = root_path(&term, root, &FxHashMap::default());
            Ok(Case {
                name: k.clone(),
                term,
                depth,
                body: parse_value(v.s(), tags)?,
            })
        })
        .collect()
}

pub struct Pass {
    pub name: String,
    pub before: Option<String>,
    pub after: Option<String>,
    pub repeat: bool,
    pub mounted: bool,
    pub groups: Vec<Arc<Vec<Case>>>,
    pub by_kind: FxHashMap<u32, Vec<(usize, usize)>>,
    pub any_kind: Vec<(usize, usize)>,
    pub kind_mask: u64,
}

pub struct Phase {
    pub name: String,
    pub walks: Vec<u32>,
    pub bottom_up: bool,
    pub local_rewrite: bool,
    pub mutates_tree: bool,
}

pub struct Plan {
    pub bits: Arc<[u32]>,
    pub program: Program,
    pub phases: Vec<Phase>,
    pub passes: Vec<Vec<Vec<Pass>>>,
    pub scope_names: Vec<String>,
    pub variants: FxHashMap<u32, Vec<Vec<Elem>>>,
    pub mount_kind: u32,
    pub sets: FxHashMap<String, u32>,
}

struct Mod {
    name: String,
    applies: Option<Vec<String>>,
    when: Vec<Elem>,
    imports: Vec<String>,
    y: Y,
}

enum Named {
    Fn(u32, bool),
    List(Y),
}

pub fn load_plan(
    pipeline: &str,
    modules: &[(String, String)],
    natives: &[(&str, Native)],
    scopes: &[(String, Vec<String>)],
) -> Result<Plan, String> {
    let p = parse_yaml("pipeline.yaml", pipeline)?;
    let edges = p.get("edges").map(Y::strs).unwrap_or_default();
    let attrs = p.get("edge_attributes").map(Y::strs).unwrap_or_default();
    let scope_kinds = p.get("scopes").map(Y::syms).unwrap_or_default();
    let mut phases: Vec<Phase> = p
        .get("phases")
        .map(Y::list)
        .unwrap_or_default()
        .into_iter()
        .map(|ph| Phase {
            name: ph.get("name").map_or("", Y::s).to_owned(),
            walks: ph.get("walks").map(Y::syms).unwrap_or_default(),
            bottom_up: ph.get("order").is_some_and(|o| o.s() == "bottom_up"),
            local_rewrite: ph.get("reads").is_none(),
            mutates_tree: false,
        })
        .collect();

    let mut mods = Vec::new();
    let mut tags = Tags::default();
    for (path, text) in modules {
        let y = parse_yaml(path, text)?;
        let applies_v = y.pointer("/module/applies");
        let when = y
            .pointer("/module/applies/when")
            .map(Y::strs)
            .unwrap_or_default()
            .iter()
            .map(|s| parse_pattern(s, &mut tags))
            .collect::<Result<_, _>>()?;
        let applies = match applies_v {
            Some(Y::String(s)) if s == "all" => Some(Vec::new()),
            Some(a) => a.get("scope").map(Y::strs),
            None => None,
        };
        mods.push(Mod {
            name: y.pointer("/module/name").map_or("", Y::s).to_owned(),
            applies,
            when,
            imports: y
                .pointer("/module/imports")
                .map(Y::strs)
                .unwrap_or_default(),
            y,
        });
    }

    let mut functions = Vec::new();
    let mut base = Scope::default();
    for &(name, f) in natives {
        base.names.insert(intern(name), functions.len() as u32);
        functions.push(Function::Native(f));
    }

    let root = intern("ROOT");
    let mut named: Vec<Vec<(String, Named)>> = Vec::new();
    for m in &mods {
        let mut out = Vec::new();
        for (k, body) in m.y.get("define").into_iter().flat_map(Y::map) {
            let (ov, name, params) = parse_sig(k)?;
            match body {
                Y::Array(_) => out.push((name, Named::List(body.clone()))),
                _ => {
                    let body = match body {
                        Y::Object(c) => parse_cases(c, root, &mut tags).map(Body::Cases),
                        _ => parse_value(body.s(), &mut tags).map(Body::Expr),
                    }
                    .map_err(|e| format!("{}: {name}: {e}", m.name))?;
                    let name_sym = intern(&name);
                    out.push((name.clone(), Named::Fn(functions.len() as u32, ov)));
                    functions.push(Function::Define(Define {
                        name,
                        name_sym,
                        params,
                        body,
                        memo: true,
                    }));
                }
            }
        }
        named.push(out);
    }

    let mut compiled: FxHashMap<usize, Arc<Vec<Case>>> = FxHashMap::default();
    let (mut program_scopes, mut passes, mut scope_names, mut sees_of) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut variants = FxHashMap::default();
    let all: Vec<(String, Vec<String>)> = std::iter::once((String::new(), Vec::new()))
        .chain(scopes.iter().cloned())
        .collect();
    let applies = |i: usize, sc: &str| {
        mods[i]
            .applies
            .as_ref()
            .is_some_and(|a| !sc.is_empty() && a.iter().any(|x| x == sc))
    };

    for (scope, sees) in &all {
        let conds: Vec<usize> = (0..mods.len())
            .filter(|&i| applies(i, scope) && !mods[i].when.is_empty())
            .collect();
        if !conds.is_empty() {
            variants.insert(
                scope_names.len() as u32,
                conds.iter().map(|&i| mods[i].when.clone()).collect(),
            );
        }
        for mask in 0..1usize << conds.len() {
            let mut order: Vec<usize> = (0..mods.len())
                .filter(|&i| mods[i].applies.as_ref().is_some_and(|a| a.is_empty()))
                .collect();
            let langs: Vec<usize> = (0..mods.len())
                .filter(|&i| {
                    applies(i, scope)
                        && conds
                            .iter()
                            .position(|&c| c == i)
                            .is_none_or(|b| (mask >> b) & 1 == 1)
                })
                .collect();
            let mut stack: Vec<String> = langs
                .iter()
                .flat_map(|&i| mods[i].imports.clone())
                .collect();
            let mut shared = Vec::new();
            while let Some(n) = stack.pop() {
                if let Some(i) = mods.iter().position(|m| m.name == n)
                    && !shared.contains(&i)
                    && !langs.contains(&i)
                {
                    shared.push(i);
                    stack.extend(mods[i].imports.iter().rev().cloned());
                }
            }
            shared.sort();
            order.extend(shared);
            order.extend(langs);

            let mut sc = base.clone();
            let mut lists: FxHashMap<String, &Y> = FxHashMap::default();
            let mut raw: FxHashMap<String, Vec<Y>> = FxHashMap::default();
            for &i in &order {
                for (k, v) in mods[i].y.get("data").into_iter().flat_map(Y::map) {
                    let k = k.strip_prefix("override ").unwrap_or(k).to_owned();
                    let prev = raw.get(&k).cloned().unwrap_or_default();
                    let mut vals = Vec::new();
                    for x in v.list() {
                        match x.s().strip_prefix('%') {
                            Some(r) if r.starts_with("shared.") => {
                                vals.extend(prev.iter().cloned())
                            }
                            Some(r) => vals.extend(raw.get(r).cloned().unwrap_or_default()),
                            None if x.s() != "false" => vals.push(x.clone()),
                            None => {}
                        }
                    }
                    raw.insert(k, vals);
                }
                for (name, n) in &named[i] {
                    match n {
                        Named::Fn(f, ov) => {
                            if let Some(prev) = sc.names.insert(intern(name), *f)
                                && *ov
                            {
                                sc.names.insert(intern(&format!("shared.{name}")), prev);
                            }
                        }
                        Named::List(y) => {
                            lists.insert(name.clone(), y);
                        }
                    }
                }
            }
            for (k, v) in &raw {
                sc.data
                    .insert(intern(k), v.iter().map(|x| Val::sym(x.s())).collect());
            }

            let mut per_phase = Vec::new();
            for ph in &phases {
                let mut list = Vec::new();
                for &i in &order {
                    let Some(ps) = mods[i].y.get("phases").and_then(|p| p.get(&ph.name)) else {
                        continue;
                    };
                    for pass in ps.list().iter().flat_map(|p| match p {
                        Y::String(n) => lists.get(n).map_or(Vec::new(), |y| y.list()),
                        _ => vec![*p],
                    }) {
                        let mut groups = Vec::new();
                        for r in pass.get("rules").map(Y::list).unwrap_or_default() {
                            collect_rules(
                                r,
                                &lists,
                                &sc,
                                &functions,
                                root,
                                &mut compiled,
                                &mut groups,
                                0,
                                &mut tags,
                            )?;
                        }
                        let field = |k: &str| pass.get(k).map(|v| v.s().to_owned());
                        let (by_kind, any_kind) = index_by_kind(&groups, root, &sc.data);
                        let kind_mask = by_kind.keys().fold(0u64, |m, &k| m | kind_bit(k));
                        list.push(Pass {
                            name: field("name").unwrap_or_default(),
                            before: field("before"),
                            after: field("after"),
                            repeat: field("repeat").is_some_and(|v| v == "true"),
                            mounted: field("mounted").is_some_and(|v| v == "true"),
                            groups,
                            by_kind,
                            any_kind,
                            kind_mask,
                        });
                    }
                }
                per_phase.push(arrange(list));
            }
            passes.push(per_phase);
            program_scopes.push(sc);
            scope_names.push(scope.clone());
            sees_of.push(sees.clone());
        }
    }

    for (i, sees) in sees_of.iter().enumerate() {
        program_scopes[i].sees = (0..scope_names.len())
            .filter(|&x| i * x == 0 || x == i || sees.contains(&scope_names[x]))
            .map(|x| x as u32)
            .collect();
    }

    tags.retain(|_, b| *b);
    let mut bits: Vec<u32> = tags.into_keys().collect();
    bits.sort_by_key(|&k| resolve(k));
    bits.truncate(29);

    let sets: FxHashMap<String, u32> = p
        .get("tree_sets")
        .into_iter()
        .flat_map(Y::map)
        .map(|(name, role)| (role.s().to_owned(), intern(name)))
        .collect();
    let set_syms: FxHashSet<u32> = sets.values().copied().collect();
    mark_memo_defines(&program_scopes, &mut functions);
    for (pi, ph) in phases.iter_mut().enumerate() {
        ph.local_rewrite = ph.local_rewrite
            && phase_is_local(pi, &passes, &program_scopes, &functions, &edges, &set_syms);
        ph.mutates_tree = phase_mutates_tree(pi, &passes, &program_scopes, &functions);
    }

    Ok(Plan {
        bits: bits.into(),
        program: Program {
            functions,
            scopes: program_scopes,
            edges,
            attrs,
            scope_kinds,
            root,
        },
        phases,
        passes,
        scope_names,
        variants,
        mount_kind: intern(p.pointer("/modules/core/kinds/mount").map_or("", Y::s)),
        sets,
    })
}

type KindDispatch = (FxHashMap<u32, Vec<(usize, usize)>>, Vec<(usize, usize)>);

fn index_by_kind(
    groups: &[Arc<Vec<Case>>],
    root: u32,
    data: &FxHashMap<u32, Vals>,
) -> KindDispatch {
    let cases: Vec<_> = groups
        .iter()
        .enumerate()
        .flat_map(|(g, cs)| cs.iter().enumerate().map(move |(c, x)| ((g, c), x)))
        .map(|(at, c)| (at, root_path(&c.term, root, data).1))
        .collect();
    let pick = |k: Option<u32>| {
        cases
            .iter()
            .filter(|(_, ks)| {
                ks.as_ref()
                    .is_none_or(|ks| k.is_some_and(|k| ks.contains(&k)))
            })
            .map(|x| x.0)
            .collect()
    };
    let kinds: FxHashSet<u32> = cases
        .iter()
        .flat_map(|x| x.1.iter().flatten().copied())
        .collect();
    (
        kinds.into_iter().map(|k| (k, pick(Some(k)))).collect(),
        pick(None),
    )
}

#[allow(clippy::too_many_arguments)]
fn collect_rules(
    r: &Y,
    lists: &FxHashMap<String, &Y>,
    sc: &Scope,
    functions: &[Function],
    root: u32,
    compiled: &mut FxHashMap<usize, Arc<Vec<Case>>>,
    out: &mut Vec<Arc<Vec<Case>>>,
    depth: usize,
    tags: &mut Tags,
) -> Result<(), String> {
    if depth > 16 {
        return Ok(());
    }
    match r {
        Y::Object(_) if let Some(x) = r.get("rules") => {
            let mut inner = Vec::new();
            collect_rules(
                x,
                lists,
                sc,
                functions,
                root,
                compiled,
                &mut inner,
                depth + 1,
                tags,
            )?;
            out.push(Arc::new(
                inner.iter().flat_map(|g| g.iter().cloned()).collect(),
            ));
        }
        Y::Object(m) => {
            let key = r as *const Y as usize;
            if let Some(c) = compiled.get(&key) {
                out.push(c.clone());
                return Ok(());
            }
            let c = Arc::new(parse_cases(m, root, tags)?);
            compiled.insert(key, c.clone());
            out.push(c);
        }
        Y::String(name) => {
            if let Some(y) = lists.get(name) {
                collect_rules(
                    y,
                    lists,
                    sc,
                    functions,
                    root,
                    compiled,
                    out,
                    depth + 1,
                    tags,
                )?;
            } else if let Some(&f) = sc.names.get(&intern(name))
                && let Function::Define(d) = &functions[f as usize]
                && let Body::Cases(c) = &d.body
            {
                out.push(Arc::new(c.clone()));
            }
        }
        Y::Array(l) => {
            for x in l {
                collect_rules(
                    x,
                    lists,
                    sc,
                    functions,
                    root,
                    compiled,
                    out,
                    depth + 1,
                    tags,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn arrange(mut list: Vec<Pass>) -> Vec<Pass> {
    for i in 0..list.len() {
        let (before, after, name) = (
            list[i].before.clone(),
            list[i].after.clone(),
            list[i].name.clone(),
        );
        let Some(at) = list.iter().position(|p| p.name == name) else {
            continue;
        };
        if let Some(b) = before
            && let Some(j) = list.iter().position(|p| p.name == b)
            && j < at
        {
            let p = list.remove(at);
            list.insert(j, p);
        }
        if let Some(a) = after
            && let Some(j) = list.iter().rposition(|p| p.name == a)
            && j > at
        {
            let p = list.remove(at);
            list.insert(j, p);
        }
    }
    list
}

fn visit_body(body: &Body, f: &mut impl FnMut(&Call)) {
    match body {
        Body::Expr(e) => visit_expr(e, f),
        Body::Cases(cs) => cs.iter().for_each(|c| {
            visit_elem(&c.term, f);
            visit_expr(&c.body, f);
        }),
    }
}

fn visit_expr(e: &Expr, f: &mut impl FnMut(&Call)) {
    match e {
        Expr::Var(_) | Expr::Lit(_) => {}
        Expr::Term(t) => visit_elem(t, f),
        Expr::Lambda(_, b) => visit_expr(b, f),
        Expr::Or(a) => a.iter().for_each(|x| visit_expr(x, f)),
        Expr::Call(c) => {
            f(c);
            c.args.iter().for_each(|a| visit_expr(a, f));
            c.named.iter().for_each(|(_, a)| visit_expr(a, f));
        }
    }
}

fn visit_elem(e: &Elem, f: &mut impl FnMut(&Call)) {
    match e {
        Elem::Alt(a) => a.iter().for_each(|x| visit_elem(x, f)),
        Elem::Capture(_, Some((_, t)), _) => visit_elem(t, f),
        Elem::Hole(x, _) | Elem::Text(Text::Hole(x)) | Elem::Tag(_, Some(Text::Hole(x))) => {
            visit_expr(x, f)
        }
        Elem::Extend(_, items) => items.iter().for_each(|it| visit_elem(&it.elem, f)),
        Elem::Node(heads, items) => {
            heads.iter().for_each(|h| visit_head(h, f));
            items.iter().for_each(|it| visit_elem(&it.elem, f));
        }
        _ => {}
    }
}

fn visit_head(h: &Head, f: &mut impl FnMut(&Call)) {
    match h {
        Head::Hole(x) => visit_expr(x, f),
        Head::Not(hs) => hs.iter().for_each(|x| visit_head(x, f)),
        _ => {}
    }
}

/// Marks `Define.memo = true` only for functions that are recursive, perform nontrivial
/// `reach`/collection queries, or compose multiple memoized queries.
/// Pure non-recursive leaf predicates run directly with zero CRAG/Deps overhead!
fn mark_memo_defines(scopes: &[Scope], functions: &mut [Function]) {
    let n = functions.len();
    let (reach_s, map_s, find_s, group_s, text_s) = (
        intern("reach"),
        intern("map"),
        intern("find"),
        intern("group"),
        intern("text"),
    );
    let (parent_s, child_s) = (intern("parent"), intern("child"));
    let mut callees: Vec<FxHashSet<u32>> = vec![FxHashSet::default(); n];
    let mut call_edges: Vec<Vec<u32>> = vec![Vec::new(); n];
    let mut heavy = vec![false; n];

    for (fid, func) in functions.iter().enumerate() {
        let Function::Define(d) = func else { continue };
        visit_body(&d.body, &mut |c| {
            if c.f == map_s
                || c.f == find_s
                || c.f == group_s
                || (c.f == text_s && c.args.len() > 1)
            {
                heavy[fid] = true;
            } else if c.f == reach_s {
                let simple_step = matches!(c.args.get(1), Some(Expr::Lit(v)) if v.len() == 1 && (v[0] == Val::Sym(parent_s) || v[0] == Val::Sym(child_s)))
                    && matches!(c.args.get(2), Some(Expr::Lit(v)) if v.as_slice() == [Val::Int(1)]);
                let simple_field = c.named.iter().any(|(k, _)| resolve(*k) == "field");
                if !simple_step && !simple_field {
                    heavy[fid] = true;
                }
            }
            for sc in scopes {
                if let Some(&target) = sc.names.get(&c.f)
                    && matches!(functions[target as usize], Function::Define(_))
                {
                    callees[fid].insert(target);
                    call_edges[fid].push(target);
                }
            }
        });
    }

    let mut memo = heavy;
    for start in 0..n {
        if memo[start] || !matches!(functions[start], Function::Define(_)) {
            continue;
        }
        let mut seen = FxHashSet::default();
        let mut stack: Vec<u32> = callees[start].iter().copied().collect();
        while let Some(u) = stack.pop() {
            if u as usize == start {
                memo[start] = true;
                break;
            }
            if seen.insert(u) {
                stack.extend(callees[u as usize].iter().copied());
            }
        }
    }

    loop {
        let mut changed = false;
        for fid in 0..n {
            if !memo[fid] && matches!(functions[fid], Function::Define(_)) {
                let mc = call_edges[fid]
                    .iter()
                    .filter(|&&t| memo[t as usize])
                    .count();
                if mc >= 2 {
                    memo[fid] = true;
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }

    for (fid, func) in functions.iter_mut().enumerate() {
        if let Function::Define(d) = func {
            d.memo = memo[fid];
        }
    }
}

/// Static soundness check: verifies phase `pi` touches zero cross-tree sets, zero edges, and zero emit.
fn phase_is_local(
    pi: usize,
    passes: &[Vec<Vec<Pass>>],
    scopes: &[Scope],
    functions: &[Function],
    edges: &[String],
    sets: &FxHashSet<u32>,
) -> bool {
    let edge_syms: FxHashSet<u32> = edges.iter().map(|e| intern(e)).collect();
    let allowed: FxHashSet<u32> = [
        "if",
        "union",
        "intersect",
        "difference",
        "map",
        "find",
        "group",
        "count",
        "only",
        "min_by",
        "max_by",
        "reach",
        "text",
        "attr",
        "data",
        "parse",
    ]
    .into_iter()
    .map(intern)
    .collect();
    let reach = intern("reach");
    let mut seen = FxHashSet::default();
    let mut ok = true;

    let check_call = |c: &Call, sc: &Scope, ok: &mut bool, queue: &mut Vec<(usize, u32)>| {
        if c.f == reach {
            if let Some(Expr::Lit(v)) = c.args.first()
                && v.iter()
                    .any(|x| matches!(x, Val::Sym(s) if sets.contains(s)))
            {
                *ok = false;
            }
            if let Some(Expr::Lit(v)) = c.args.get(1)
                && v.iter().any(|x| {
                    matches!(x, Val::Sym(s) if edge_syms.contains(&intern(resolve(*s).split('.').next().unwrap_or(""))))
                })
            {
                *ok = false;
            }
        }
        if let Some(&fid) = sc.names.get(&c.f) {
            match &functions[fid as usize] {
                Function::Native(_) if !allowed.contains(&c.f) => *ok = false,
                Function::Define(_) => queue.push((sc as *const Scope as usize, fid)),
                _ => {}
            }
        }
    };

    let mut queue = Vec::new();
    for (si, sc) in scopes.iter().enumerate() {
        for pass in &passes[si][pi] {
            for g in &pass.groups {
                for c in g.iter() {
                    visit_elem(&c.term, &mut |call| {
                        check_call(call, sc, &mut ok, &mut queue)
                    });
                    visit_expr(&c.body, &mut |call| {
                        check_call(call, sc, &mut ok, &mut queue)
                    });
                }
            }
        }
        while let Some((sp, fid)) = queue.pop() {
            if !ok {
                return false;
            }
            if seen.insert((sp, fid))
                && let Function::Define(d) = &functions[fid as usize]
            {
                visit_body(&d.body, &mut |call| {
                    check_call(call, sc, &mut ok, &mut queue)
                });
            }
        }
    }
    ok
}

/// Returns true if phase `pi` can mutate tree topology (create/replace nodes or `parse`).
/// Tag-only `Extend` rules do NOT mutate tree topology and run cleanly in parallel fixpoint laps.
fn phase_mutates_tree(
    pi: usize,
    passes: &[Vec<Vec<Pass>>],
    scopes: &[Scope],
    functions: &[Function],
) -> bool {
    let syms = (
        intern("parse"),
        intern("reach"),
        intern("intersect"),
        intern("difference"),
    );
    let mut seen = FxHashSet::default();
    for (si, sc) in scopes.iter().enumerate() {
        for pass in &passes[si][pi] {
            for g in &pass.groups {
                for c in g.iter() {
                    if expr_mutates(&c.body, sc, functions, syms, &mut seen) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn elem_mutates(e: &Elem) -> bool {
    match e {
        Elem::Extend(_, items) => items.iter().any(|it| !matches!(it.elem, Elem::Tag(..))),
        Elem::Node(..) | Elem::Text(_) | Elem::Capture(_, _, Some(_)) | Elem::Hole(_, Some(_)) => {
            true
        }
        Elem::Alt(a) => a.iter().any(elem_mutates),
        _ => false,
    }
}

fn expr_mutates(
    e: &Expr,
    sc: &Scope,
    fns: &[Function],
    syms: (u32, u32, u32, u32),
    seen: &mut FxHashSet<(usize, u32)>,
) -> bool {
    let (parse_s, reach_s, inter_s, diff_s) = syms;
    match e {
        Expr::Var(_) | Expr::Lit(_) => false,
        Expr::Term(t) => elem_mutates(t),
        Expr::Lambda(_, b) => expr_mutates(b, sc, fns, syms, seen),
        Expr::Or(a) => a.iter().any(|x| expr_mutates(x, sc, fns, syms, seen)),
        Expr::Call(c) => {
            let pat = c.f == reach_s || c.f == inter_s || c.f == diff_s;
            if c.f == parse_s
                || c.args.iter().enumerate().any(|(i, a)| {
                    !(pat && i >= 1 && matches!(a, Expr::Term(_)))
                        && expr_mutates(a, sc, fns, syms, seen)
                })
                || c.named
                    .iter()
                    .any(|(_, a)| expr_mutates(a, sc, fns, syms, seen))
            {
                return true;
            }
            let Some(&fid) = sc.names.get(&c.f) else {
                return false;
            };
            let Function::Define(d) = &fns[fid as usize] else {
                return false;
            };
            if !seen.insert((sc as *const Scope as usize, fid)) {
                return false;
            }
            match &d.body {
                Body::Expr(b) => expr_mutates(b, sc, fns, syms, seen),
                Body::Cases(cs) => cs
                    .iter()
                    .any(|case| expr_mutates(&case.body, sc, fns, syms, seen)),
            }
        }
    }
}
