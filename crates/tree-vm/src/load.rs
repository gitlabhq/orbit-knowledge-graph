use std::sync::Arc;

use pest::Parser;
use pest::iterators::Pair;
use regex::Regex;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::{Error, Val, Vals, intern, resolve};
use crate::eval::{Body, Case, Define, Function, Native, Program, Scope};
use crate::term::{Call, Elem, Expr, Head, Item, Quant, Text, root_path};

#[derive(pest_derive::Parser)]
#[grammar = "rules.pest"]
struct Rules;

#[derive(Debug, Clone)]
pub enum Y {
    Str(String),
    List(Vec<Y>),
    Map(Vec<(String, Y)>),
}

impl Y {
    pub fn get(&self, k: &str) -> Option<&Y> {
        match self {
            Y::Map(m) => m.iter().find(|e| e.0 == k).map(|e| &e.1),
            _ => None,
        }
    }
    pub fn str(&self) -> &str {
        match self {
            Y::Str(s) => s,
            _ => "",
        }
    }
    pub fn list(&self) -> Vec<&Y> {
        match self {
            Y::List(l) => l.iter().collect(),
            Y::Str(_) => vec![self],
            _ => Vec::new(),
        }
    }
    pub fn map(&self) -> &[(String, Y)] {
        match self {
            Y::Map(m) => m,
            _ => &[],
        }
    }
    pub fn strs(&self) -> Vec<String> {
        self.list()
            .into_iter()
            .map(|y| y.str().to_owned())
            .collect()
    }
    fn syms(&self) -> Vec<u32> {
        self.list().into_iter().map(|y| intern(y.str())).collect()
    }
}

pub fn yaml(name: &str, text: &str) -> Result<Y, Error> {
    let v = serde_saphyr::from_str(text).map_err(|e| Error::new("yaml", format!("{name}: {e}")))?;
    Ok(from_json(v))
}

fn from_json(v: serde_json::Value) -> Y {
    match v {
        serde_json::Value::Array(l) => Y::List(l.into_iter().map(from_json).collect()),
        serde_json::Value::Object(m) => {
            Y::Map(m.into_iter().map(|(k, v)| (k, from_json(v))).collect())
        }
        serde_json::Value::String(s) => Y::Str(s),
        serde_json::Value::Null => Y::Str("none".into()),
        other => Y::Str(other.to_string()),
    }
}

fn fail(what: &str, src: &str, e: impl std::fmt::Display) -> Error {
    Error::new("rule", format!("{what} {src:?}: {e}"))
}

fn parse<'s>(rule: Rule, src: &'s str, tags: &mut Tags) -> Result<Pair<'s, Rule>, Error> {
    let mut p = Rules::parse(rule, src).map_err(|e| fail(&format!("{rule:?}"), src, e))?;
    let p = p.next().expect("parse");
    let all = p.clone().into_inner().flatten();
    for t in all.filter(|t| t.as_rule() == Rule::tag) {
        let mut it = t.into_inner();
        let k = intern(&it.next().expect("key").as_str()[1..]);
        *tags.entry(k).or_insert(true) &= it.next().is_none();
    }
    Ok(p)
}

pub type Tags = FxHashMap<u32, bool>;

pub fn pattern(src: &str, tags: &mut Tags) -> Result<Elem, Error> {
    let alts: Vec<Elem> = parse(Rule::pattern, src, tags)?
        .into_inner()
        .filter(|x| x.as_rule() == Rule::item)
        .map(|x| item(x).elem)
        .collect();
    Ok(one_or_alt(alts))
}

pub fn value(src: &str, tags: &mut Tags) -> Result<Expr, Error> {
    let p = parse(Rule::value, src, tags)?;
    Ok(expr(p.into_inner().next().expect("expr")))
}

pub fn sig(src: &str) -> Result<(bool, String, Vec<u32>), Error> {
    let mut p = Rules::parse(Rule::sig, src).map_err(|e| fail("signature", src, e))?;
    let (mut ov, mut name, mut params) = (false, String::new(), Vec::new());
    for x in p.next().expect("sig").into_inner() {
        match x.as_rule() {
            Rule::override_kw => ov = true,
            Rule::name => name = x.as_str().to_owned(),
            Rule::var => params.push(intern(&x.as_str()[1..])),
            _ => {}
        }
    }
    Ok((ov, name, params))
}

fn one_or_alt(mut v: Vec<Elem>) -> Elem {
    if v.len() == 1 {
        v.pop().expect("one")
    } else {
        Elem::Alt(v)
    }
}

fn unquote(s: &str) -> &str {
    &s[1..s.len() - 1]
}

fn term(p: Pair<'_, Rule>) -> Elem {
    one_or_alt(p.into_inner().map(node).collect())
}

fn node(p: Pair<'_, Rule>) -> Elem {
    let mut it = p.into_inner();
    let mut neg = false;
    let mut heads = Vec::new();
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
    Elem::Node(heads, it.map(item).collect())
}

fn item(p: Pair<'_, Rule>) -> Item {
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
                    match y.as_rule() {
                        Rule::neg => out.neg = true,
                        _ => out.elem = elem(y),
                    }
                }
            }
            _ => out.elem = elem(x),
        }
    }
    out
}

fn rekind(p: Option<Pair<'_, Rule>>) -> Option<u32> {
    p.map(|r| intern(r.into_inner().next().expect("kind").as_str()))
}

fn text(p: Pair<'_, Rule>) -> Text {
    match p.as_rule() {
        Rule::string => Text::Lit(intern(unquote(p.as_str()))),
        Rule::regex => {
            let body = unquote(p.as_str()).replace("\\/", "/");
            Text::Re(Regex::new(&body).unwrap_or_else(|_| Regex::new("$^").expect("regex")))
        }
        Rule::data | Rule::var => Text::Hole(sigil(p.as_str())),
        Rule::splice => {
            let x = p.into_inner().next().expect("splice");
            match x.as_rule() {
                Rule::var => Text::Hole(sigil(x.as_str())),
                _ => Text::Hole(expr(x.into_inner().next().expect("expr"))),
            }
        }
        Rule::literal | Rule::number => Text::Lit(intern(p.as_str())),
        Rule::hole => Text::Hole(expr(p.into_inner().next().expect("expr"))),
        _ => Text::Lit(intern(p.as_str())),
    }
}

fn elem(p: Pair<'_, Rule>) -> Elem {
    match p.as_rule() {
        Rule::any => Elem::Any,
        Rule::term => term(p),
        Rule::text => Elem::Text(text(p.into_inner().next().expect("text"))),
        Rule::tag => {
            let mut it = p.into_inner();
            let k = intern(&it.next().expect("key").as_str()[1..]);
            Elem::Tag(k, it.next().map(text))
        }
        Rule::hole => {
            let mut it = p.into_inner();
            Elem::Hole(expr(it.next().expect("expr")), rekind(it.next()))
        }
        Rule::extend => {
            let mut it = p.into_inner();
            let open = it.next().expect("open").as_str();
            Elem::Extend(intern(&open[1..open.len() - 1]), it.map(item).collect())
        }
        Rule::capture => {
            let mut it = p.into_inner().peekable();
            let name = intern(&it.next().expect("var").as_str()[1..]);
            let mut test = None;
            let mut rk = None;
            for x in it {
                match x.as_rule() {
                    Rule::term => test = Some((false, Box::new(term(x)))),
                    Rule::neg_term => {
                        test = Some((true, Box::new(term(x.into_inner().next().expect("term")))))
                    }
                    Rule::rekind => rk = rekind(Some(x)),
                    _ => {}
                }
            }
            Elem::Capture(name, test, rk)
        }
        _ => Elem::Any,
    }
}

fn call_expr(path: &str, args: Vec<Expr>, named: Vec<(u32, Expr)>, free: Vec<u32>) -> Expr {
    Expr::Call(Arc::new(Call {
        f: intern(path),
        args,
        named,
        free,
    }))
}

fn sigil(s: &str) -> Expr {
    match s.split_at(1) {
        ("%", name) => call_expr(
            "data",
            vec![Expr::Lit(Val::sym(name).one())],
            vec![],
            vec![],
        ),
        (_, name) => Expr::Var(intern(name)),
    }
}

fn atom(p: Pair<'_, Rule>) -> Expr {
    match p.as_rule() {
        Rule::lambda => {
            let mut it = p.into_inner();
            let v = intern(&it.next().expect("var").as_str()[1..]);
            Expr::Lambda(v, Arc::new(expr(it.next().expect("body"))))
        }
        Rule::call => call(p, None),
        Rule::term => Expr::Term(Arc::new(term(p))),
        Rule::hole | Rule::extend => Expr::Term(Arc::new(elem(p))),
        Rule::var => Expr::Var(intern(&p.as_str()[1..])),
        Rule::data => sigil(p.as_str()),
        Rule::string => Expr::Lit(Val::sym(unquote(p.as_str())).one()),
        Rule::number => Expr::Lit(Val::Int(p.as_str().parse().unwrap_or(0)).one()),
        Rule::literal if p.as_str() == "none" => Expr::Lit(Val::Stop.one()),
        Rule::literal if p.as_str() == "false" => Expr::Lit(Default::default()),
        _ => Expr::Lit(Val::sym(p.as_str()).one()),
    }
}

fn call(p: Pair<'_, Rule>, first: Option<Expr>) -> Expr {
    let mut it = p.into_inner();
    let path = it.next().expect("path").as_str().to_owned();
    let mut args: Vec<Expr> = first.into_iter().collect();
    let mut named = Vec::new();
    let mut free = Vec::new();
    let mut read = |p: &Pair<'_, Rule>| {
        let all = std::iter::once(p.clone()).chain(p.clone().into_inner().flatten());
        let vars = all.filter(|v| v.as_rule() == Rule::var);
        free.extend(vars.map(|v| intern(&v.as_str()[1..])));
    };
    if let Some(a) = it.next() {
        for x in a.into_inner() {
            match x.as_rule() {
                Rule::named => {
                    let mut n = x.into_inner();
                    let k = intern(n.next().expect("name").as_str());
                    let v = n.next().expect("value");
                    if k != intern("key") {
                        read(&v);
                    }
                    let v = match bare(&v) {
                        Some(s) => Expr::Lit(Val::sym(&s).one()),
                        None => expr(v),
                    };
                    named.push((k, v));
                }
                _ if args.is_empty() => args.push(expr(x)),
                _ => {
                    read(&x);
                    args.push(expr(x))
                }
            }
        }
    }
    call_expr(&path, args, named, free)
}

fn bare(p: &Pair<'_, Rule>) -> Option<String> {
    let s = p.as_str().trim();
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
        .then(|| s.to_owned())
        .filter(|s| {
            !matches!(s.as_str(), "none" | "true" | "false" | "opaque")
                && !s.chars().all(|c| c.is_ascii_digit())
        })
}

pub fn expr(p: Pair<'_, Rule>) -> Expr {
    let mut alts: Vec<Expr> = p
        .into_inner()
        .filter(|x| x.as_rule() == Rule::pipe)
        .map(pipe)
        .collect();
    if alts.len() == 1 {
        alts.pop().expect("one")
    } else {
        Expr::Or(alts)
    }
}

fn pipe(p: Pair<'_, Rule>) -> Expr {
    let mut it = p.into_inner();
    let mut acc = atom(it.next().expect("atom"));
    for c in it {
        acc = call(c, Some(acc));
    }
    acc
}

pub fn define(name: &str, params: Vec<u32>, body: &Y, tags: &mut Tags) -> Result<Define, Error> {
    let root = intern("ROOT");
    let body = match body {
        Y::Str(s) => Body::Expr(value(s, tags)?),
        Y::Map(m) => Body::Cases(cases(m, root, tags)?),
        Y::List(_) => Body::Cases(Vec::new()),
    };
    Ok(Define {
        name: name.to_owned(),
        params,
        body,
    })
}

pub fn cases(m: &[(String, Y)], root: u32, tags: &mut Tags) -> Result<Vec<Case>, Error> {
    m.iter()
        .map(|(k, v)| {
            let term = pattern(k, tags)?;
            let (depth, _) = root_path(&term, root, &FxHashMap::default());
            Ok(Case {
                name: k.clone(),
                term,
                depth,
                body: value(v.str(), tags)?,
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
}

pub struct Phase {
    pub name: String,
    pub walks: Vec<u32>,
    pub bottom_up: bool,
    pub budget: Option<(String, String)>,
}

pub struct Plan {
    pub bits: Arc<[u32]>,
    pub program: Program,
    pub phases: Vec<Phase>,
    pub passes: Vec<Vec<Vec<Pass>>>,
    pub scope_names: Vec<String>,
    pub variants: FxHashMap<u32, Vec<Vec<Elem>>>,
    pub mount_kind: u32,
    pub settings: Vec<FxHashMap<String, Vec<Vec<String>>>>,
    pub failures: FxHashMap<String, String>,
    pub sets: FxHashMap<String, u32>,
}

struct Module {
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

pub fn plan(
    pipeline: &str,
    modules: &[(&str, &str)],
    natives: &[(String, Native)],
    scopes: &[(String, Vec<String>)],
) -> Result<Plan, Error> {
    let p = yaml("pipeline.yaml", pipeline)?;
    let edges = p.get("edges").map(Y::strs).unwrap_or_default();
    let attrs = p.get("edge_attributes").map(Y::strs).unwrap_or_default();
    let scope_kinds = p.get("scopes").map(Y::syms).unwrap_or_default();
    let phases: Vec<Phase> = p
        .get("phases")
        .map(Y::list)
        .unwrap_or_default()
        .into_iter()
        .map(|ph| Phase {
            name: ph.get("name").map_or("", Y::str).to_owned(),
            walks: ph.get("walks").map(Y::syms).unwrap_or_default(),
            bottom_up: ph.get("order").is_some_and(|o| o.str() == "bottom_up"),
            budget: ph.get("budget").and_then(|b| {
                let label = b.get("label").or(ph.get("name"))?.str().to_owned();
                Some((label, b.get("tree")?.str().to_owned()))
            }),
        })
        .collect();
    let mut failures = FxHashMap::default();
    if let Some(f) = p.get("failures") {
        for (k, v) in f.map() {
            match v {
                Y::Map(m) => {
                    failures.extend(m.iter().map(|(a, b)| (a.clone(), b.str().to_owned())))
                }
                _ => {
                    failures.insert(k.clone(), v.str().to_owned());
                }
            }
        }
    }
    let mut mods = Vec::new();
    let mut tags = Tags::default();
    for (path, text) in modules {
        let y = yaml(path, text)?;
        let head = y.get("module").cloned().unwrap_or(Y::Map(Vec::new()));
        let applies = head.get("applies");
        let when = applies
            .and_then(|a| a.get("when"))
            .map(Y::strs)
            .unwrap_or_default()
            .iter()
            .map(|s| pattern(s, &mut tags))
            .collect::<Result<_, _>>()?;
        let applies = match applies {
            Some(Y::Str(s)) if s == "all" => Some(Vec::new()),
            Some(a) => a.get("scope").map(Y::strs),
            None => None,
        };
        mods.push(Module {
            name: head.get("name").map_or("", Y::str).to_owned(),
            applies,
            when,
            imports: head.get("imports").map(Y::strs).unwrap_or_default(),
            y,
        });
    }
    let mut functions: Vec<Function> = Vec::new();
    let mut base = Scope::default();
    for (name, f) in natives {
        base.names.insert(intern(name), functions.len() as u32);
        functions.push(Function::Native(*f));
    }
    let mut named: Vec<Vec<(String, Named)>> = Vec::new();
    for m in &mods {
        let mut out = Vec::new();
        for (k, body) in m.y.get("define").map(Y::map).unwrap_or_default() {
            let (ov, name, params) = sig(k)?;
            match body {
                Y::List(_) => out.push((name, Named::List(body.clone()))),
                _ => {
                    let d = define(&name, params, body, &mut tags)
                        .map_err(|e| Error::new("rule", format!("{}: {name}: {e}", m.name)))?;
                    out.push((name, Named::Fn(functions.len() as u32, ov)));
                    functions.push(Function::Define(d));
                }
            }
        }
        named.push(out);
    }
    let root = intern("ROOT");
    let mut compiled: FxHashMap<usize, Arc<Vec<Case>>> = FxHashMap::default();
    let mut program_scopes = Vec::new();
    let mut passes = Vec::new();
    let mut scope_names = Vec::new();
    let mut settings = Vec::new();
    let mut sees_of = Vec::new();
    let mut variants = FxHashMap::default();
    let all: Vec<(String, Vec<String>)> = std::iter::once((String::new(), Vec::new()))
        .chain(scopes.iter().cloned())
        .collect();
    let applies = |i: usize, scope: &str| {
        mods[i]
            .applies
            .as_ref()
            .is_some_and(|a| !scope.is_empty() && a.iter().any(|x| x == scope))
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
                            .is_none_or(|b| mask >> b & 1 == 1)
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
                for (k, v) in mods[i].y.get("data").map(Y::map).unwrap_or_default() {
                    let k = k.strip_prefix("override ").unwrap_or(k).to_owned();
                    let prev = raw.get(&k).cloned().unwrap_or_default();
                    let mut vals = Vec::new();
                    for x in v.list() {
                        match x.str().strip_prefix('%') {
                            Some(r) => match r.strip_prefix("shared.") {
                                Some(_) => vals.extend(prev.iter().cloned()),
                                None => vals.extend(raw.get(r).cloned().unwrap_or_default()),
                            },
                            None if x.str() != "false" => vals.push(x.clone()),
                            None => {}
                        }
                    }
                    raw.insert(k, vals);
                }
                for (name, n) in &named[i] {
                    match n {
                        Named::Fn(f, ov) => {
                            let s = intern(name);
                            if let Some(prev) = sc.names.insert(s, *f)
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
            let mut set: FxHashMap<String, Vec<Vec<String>>> = FxHashMap::default();
            for (k, v) in &raw {
                sc.data
                    .insert(intern(k), v.iter().map(|x| Val::sym(x.str())).collect());
                set.insert(k.clone(), v.iter().map(|x| x.strs()).collect());
            }
            settings.push(set);
            let names = Names {
                lists: &lists,
                sc: &sc,
                functions: &functions,
                root,
            };
            let mut per_phase = Vec::new();
            for ph in &phases {
                let mut list: Vec<Pass> = Vec::new();
                for &i in &order {
                    let Some(ps) = mods[i].y.get("phases").and_then(|p| p.get(&ph.name)) else {
                        continue;
                    };
                    for pass in ps.list().iter().flat_map(|p| match p {
                        Y::Str(n) => lists.get(n).map_or(Vec::new(), |y| y.list()),
                        _ => vec![*p],
                    }) {
                        let mut groups = Vec::new();
                        for r in pass.get("rules").map(Y::list).unwrap_or_default() {
                            rules(r, &names, &mut compiled, &mut groups, 0, &mut tags)?;
                        }
                        let field = |k: &str| pass.get(k).map(|v| v.str().to_owned());
                        let (by_kind, any_kind) = by_kind(&groups, root, &sc.data);
                        list.push(Pass {
                            name: field("name").unwrap_or_default(),
                            before: field("before"),
                            after: field("after"),
                            repeat: field("repeat").is_some_and(|v| v == "true"),
                            mounted: field("mounted").is_some_and(|v| v == "true"),
                            groups,
                            by_kind,
                            any_kind,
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
    bits.truncate(30);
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
        mount_kind: intern(
            p.get("modules")
                .and_then(|m| m.get("core"))
                .and_then(|m| m.get("kinds"))
                .and_then(|m| m.get("mount"))
                .map_or("", Y::str),
        ),
        settings,
        failures,
        sets: p
            .get("tree_sets")
            .map(Y::map)
            .unwrap_or_default()
            .iter()
            .map(|(name, role)| (role.str().to_owned(), intern(name)))
            .collect(),
    })
}

type ByKind = (FxHashMap<u32, Vec<(usize, usize)>>, Vec<(usize, usize)>);

fn by_kind(groups: &[Arc<Vec<Case>>], root: u32, data: &FxHashMap<u32, Vals>) -> ByKind {
    let cases: Vec<_> = (groups.iter().enumerate())
        .flat_map(|(g, cs)| cs.iter().enumerate().map(move |(c, x)| ((g, c), x)))
        .map(|(at, c)| (at, root_path(&c.term, root, data).1))
        .collect();
    let pick = |k: Option<u32>| {
        (cases.iter())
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

struct Names<'a> {
    lists: &'a FxHashMap<String, &'a Y>,
    sc: &'a Scope,
    functions: &'a [Function],
    root: u32,
}

fn rules(
    r: &Y,
    names: &Names<'_>,
    compiled: &mut FxHashMap<usize, Arc<Vec<Case>>>,
    out: &mut Vec<Arc<Vec<Case>>>,
    depth: usize,
    tags: &mut Tags,
) -> Result<(), Error> {
    if depth > 16 {
        return Ok(());
    }
    match r {
        Y::Map(_) if r.get("rules").is_some() => {
            let mut inner = Vec::new();
            rules(
                &r.get("rules").cloned().unwrap_or(Y::List(Vec::new())),
                names,
                compiled,
                &mut inner,
                depth + 1,
                tags,
            )?;
            out.push(Arc::new(
                inner.iter().flat_map(|g| g.iter().cloned()).collect(),
            ));
        }
        Y::Map(m) => {
            let key = r as *const Y as usize;
            if let Some(c) = compiled.get(&key) {
                out.push(c.clone());
                return Ok(());
            }
            let c = Arc::new(cases(m, names.root, tags)?);
            compiled.insert(key, c.clone());
            out.push(c);
        }
        Y::Str(name) => {
            if let Some(y) = names.lists.get(name) {
                for x in y.list() {
                    rules(x, names, compiled, out, depth + 1, tags)?;
                }
            } else if let Some(&f) = names.sc.names.get(&intern(name))
                && let Function::Define(d) = &names.functions[f as usize]
                && let Body::Cases(c) = &d.body
            {
                out.push(Arc::new(c.clone()));
            }
        }
        Y::List(l) => {
            for x in l {
                rules(x, names, compiled, out, depth + 1, tags)?;
            }
        }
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
