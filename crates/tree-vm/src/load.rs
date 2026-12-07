use std::sync::Arc;

use pest::Parser;
use pest::iterators::Pair;
use regex::Regex;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};

use rustc_hash::FxHashMap;

use crate::base::{Error, Val, intern};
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
}

impl<'de> Deserialize<'de> for Y {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Y;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("yaml")
            }
            fn visit_str<E>(self, v: &str) -> Result<Y, E> {
                Ok(Y::Str(v.to_owned()))
            }
            fn visit_bool<E>(self, v: bool) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_unit<E>(self) -> Result<Y, E> {
                Ok(Y::Str("none".into()))
            }
            fn visit_none<E>(self) -> Result<Y, E> {
                Ok(Y::Str("none".into()))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Y, A::Error> {
                let mut out = Vec::new();
                while let Some(x) = a.next_element()? {
                    out.push(x);
                }
                Ok(Y::List(out))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Y, A::Error> {
                let mut out = Vec::new();
                while let Some((k, v)) = a.next_entry::<Y, Y>()? {
                    out.push((k.str().to_owned(), v));
                }
                Ok(Y::Map(out))
            }
        }
        d.deserialize_any(V)
    }
}

pub fn yaml(name: &str, text: &str) -> Result<Y, Error> {
    serde_saphyr::from_str(text).map_err(|e| Error::new("yaml", format!("{name}: {e}")))
}

fn fail(what: &str, src: &str, e: impl std::fmt::Display) -> Error {
    Error::new("rule", format!("{what} {src:?}: {e}"))
}

pub fn pattern(src: &str) -> Result<Elem, Error> {
    let mut p = Rules::parse(Rule::pattern, src).map_err(|e| fail("pattern", src, e))?;
    let alts: Vec<Elem> = p
        .next()
        .expect("pattern")
        .into_inner()
        .filter(|x| x.as_rule() == Rule::item)
        .map(|x| item(x).elem)
        .collect();
    Ok(one_or_alt(alts))
}

pub fn value(src: &str) -> Result<Expr, Error> {
    let mut p = Rules::parse(Rule::value, src).map_err(|e| fail("value", src, e))?;
    Ok(expr(
        p.next().expect("value").into_inner().next().expect("expr"),
    ))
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
    let heads = it
        .next()
        .expect("head")
        .into_inner()
        .map(|h| match h.as_rule() {
            Rule::any => Head::Any,
            Rule::var | Rule::data => Head::Hole(sigil(h.as_str())),
            Rule::string => Head::Kind(intern(unquote(h.as_str()))),
            _ => match h.as_str() {
                "_" => Head::Any,
                "_*_named" => Head::Named,
                k => Head::Kind(intern(k)),
            },
        });
    let heads: Vec<Head> = heads.collect();
    let heads = if heads.iter().all(|h| matches!(h, Head::Any)) {
        vec![Head::Any]
    } else {
        heads
    };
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

fn call_expr(path: &str, args: Vec<Expr>, named: Vec<(u32, Expr)>) -> Expr {
    Expr::Call(Arc::new(Call {
        f: intern(path),
        args,
        named,
    }))
}

fn sigil(s: &str) -> Expr {
    match s.split_at(1) {
        ("%", name) => call_expr("data", vec![Expr::Lit(Val::sym(name).one())], Vec::new()),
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
        Rule::data => call_expr(
            "data",
            vec![Expr::Lit(Val::sym(&p.as_str()[1..]).one())],
            Vec::new(),
        ),
        Rule::string => Expr::Lit(Val::sym(unquote(p.as_str())).one()),
        Rule::number => Expr::Lit(Val::Int(p.as_str().parse().unwrap_or(0)).one()),
        Rule::literal => match p.as_str() {
            "none" => Expr::Lit(Val::Stop.one()),
            s => Expr::Lit(Val::sym(s).one()),
        },
        _ => Expr::Lit(Val::sym(p.as_str()).one()),
    }
}

fn call(p: Pair<'_, Rule>, first: Option<Expr>) -> Expr {
    let mut it = p.into_inner();
    let path = it.next().expect("path").as_str().to_owned();
    let mut args: Vec<Expr> = first.into_iter().collect();
    let mut named = Vec::new();
    if let Some(a) = it.next() {
        for x in a.into_inner() {
            match x.as_rule() {
                Rule::named => {
                    let mut n = x.into_inner();
                    let k = intern(n.next().expect("name").as_str());
                    let v = n.next().expect("value");
                    let v = match bare(&v) {
                        Some(s) => Expr::Lit(Val::sym(&s).one()),
                        None => expr(v),
                    };
                    named.push((k, v));
                }
                _ => args.push(expr(x)),
            }
        }
    }
    call_expr(&path, args, named)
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

pub fn define(name: &str, params: Vec<u32>, body: &Y) -> Result<Define, Error> {
    let root = intern("ROOT");
    let body = match body {
        Y::Str(s) => Body::Expr(value(s)?),
        Y::Map(m) => Body::Cases(cases(m, root)?),
        Y::List(_) => Body::Cases(Vec::new()),
    };
    Ok(Define {
        name: name.to_owned(),
        params,
        body,
    })
}

pub fn cases(m: &[(String, Y)], root: u32) -> Result<Vec<Case>, Error> {
    m.iter()
        .map(|(k, v)| {
            let term = pattern(k)?;
            let (depth, kinds) = root_path(&term, root);
            Ok(Case {
                kinds,
                term,
                depth,
                body: value(v.str())?,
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
}

pub struct Phase {
    pub name: String,
    pub walks: Vec<u32>,
    pub children_first: bool,
}

pub struct Plan {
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
    let scope_kinds = p
        .get("scopes")
        .map(Y::strs)
        .unwrap_or_default()
        .iter()
        .map(|s| intern(s))
        .collect();
    let phases: Vec<Phase> = p
        .get("phases")
        .map(Y::list)
        .unwrap_or_default()
        .into_iter()
        .map(|ph| Phase {
            name: ph
                .get("name")
                .map(|n| n.str().to_owned())
                .unwrap_or_default(),
            walks: ph
                .get("walks")
                .map(Y::strs)
                .unwrap_or_default()
                .iter()
                .map(|s| intern(s))
                .collect(),
            children_first: ph.get("order").is_some_and(|o| o.str() == "children_first"),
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
    for (path, text) in modules {
        let y = yaml(path, text)?;
        let head = y.get("module").cloned().unwrap_or(Y::Map(Vec::new()));
        let applies = head.get("applies");
        let when = applies
            .and_then(|a| a.get("when"))
            .map(Y::strs)
            .unwrap_or_default()
            .iter()
            .map(|s| pattern(s))
            .collect::<Result<_, _>>()?;
        let applies = match applies {
            Some(Y::Str(s)) if s == "all" => Some(Vec::new()),
            Some(a) => a.get("scope").map(Y::strs),
            None => None,
        };
        mods.push(Module {
            name: head
                .get("name")
                .map(|n| n.str().to_owned())
                .unwrap_or_default(),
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
                    let d = define(&name, params, body)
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
                if let Some(i) = mods.iter().position(|m| m.name == n) {
                    if !shared.contains(&i) && !langs.contains(&i) {
                        shared.push(i);
                        stack.extend(mods[i].imports.iter().rev().cloned());
                    }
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
                            None => vals.push(x.clone()),
                        }
                    }
                    raw.insert(k, vals);
                }
                for (name, n) in &named[i] {
                    match n {
                        Named::Fn(f, ov) => {
                            let s = intern(name);
                            if let Some(prev) = sc.names.insert(s, *f) {
                                if *ov {
                                    sc.names.insert(intern(&format!("shared.{name}")), prev);
                                }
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
                    .insert(intern(k), v.iter().map(|x| intern(x.str())).collect());
                set.insert(k.clone(), v.iter().map(|x| x.strs()).collect());
            }
            settings.push(set);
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
                            rules(
                                r,
                                &lists,
                                &sc,
                                &functions,
                                root,
                                &mut compiled,
                                &mut groups,
                                0,
                            )?;
                        }
                        let field = |k: &str| pass.get(k).map(|v| v.str().to_owned());
                        list.push(Pass {
                            name: field("name").unwrap_or_default(),
                            before: field("before"),
                            after: field("after"),
                            repeat: field("repeat").is_some_and(|v| v == "true"),
                            mounted: field("mounted").is_some_and(|v| v == "true"),
                            groups,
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
        let mut v: Vec<u32> = sees
            .iter()
            .filter_map(|s| scope_names.iter().position(|n| n == s))
            .map(|x| x as u32)
            .collect();
        v.push(i as u32);
        program_scopes[i].sees = v;
    }
    Ok(Plan {
        program: Program {
            functions,
            scopes: program_scopes,
            edges,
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

#[allow(clippy::too_many_arguments)]
fn rules(
    r: &Y,
    lists: &FxHashMap<String, &Y>,
    sc: &Scope,
    functions: &[Function],
    root: u32,
    compiled: &mut FxHashMap<usize, Arc<Vec<Case>>>,
    out: &mut Vec<Arc<Vec<Case>>>,
    depth: usize,
) -> Result<(), Error> {
    if depth > 16 {
        return Ok(());
    }
    match r {
        Y::Map(_) if r.get("rules").is_some() => {
            let mut inner = Vec::new();
            rules(
                &r.get("rules").cloned().unwrap_or(Y::List(Vec::new())),
                lists,
                sc,
                functions,
                root,
                compiled,
                &mut inner,
                depth + 1,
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
            let c = Arc::new(cases(m, root)?);
            compiled.insert(key, c.clone());
            out.push(c);
        }
        Y::Str(name) => {
            if let Some(y) = lists.get(name) {
                for x in y.list() {
                    rules(x, lists, sc, functions, root, compiled, out, depth + 1)?;
                }
            } else if let Some(&f) = sc.names.get(&intern(name)) {
                if let Function::Define(d) = &functions[f as usize] {
                    if let Body::Cases(c) = &d.body {
                        out.push(Arc::new(c.clone()));
                    }
                }
            }
        }
        Y::List(l) => {
            for x in l {
                rules(x, lists, sc, functions, root, compiled, out, depth + 1)?;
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
        if let Some(b) = before {
            if let Some(j) = list.iter().position(|p| p.name == b) {
                if j < at {
                    let p = list.remove(at);
                    list.insert(j, p);
                }
            }
        }
        if let Some(a) = after {
            if let Some(j) = list.iter().rposition(|p| p.name == a) {
                if j > at {
                    let p = list.remove(at);
                    list.insert(j, p);
                }
            }
        }
    }
    list
}
