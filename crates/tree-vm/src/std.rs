use regex::Regex;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::{Loc, Val, Vals, dedup, intern, live, preorder, resolve};
use crate::eval::{Cx, Module, Native, sym};
use crate::term::{Call, Elem, Env, Expr};
use crate::tree::NAMED_FLAG;

pub struct Std;

impl Module for Std {
    fn functions() -> Vec<(&'static str, Native)> {
        vec![
            ("if", if_),
            ("union", union),
            ("intersect", |cx, c, env| filter(cx, c, env, true)),
            ("difference", |cx, c, env| filter(cx, c, env, false)),
            ("map", map),
            ("find", find),
            ("group", group),
            ("count", |cx, c, env| {
                Val::Int(live(&cx.arg(c, 0, env)).len() as i64).one()
            }),
            ("only", only),
            ("min_by", |cx, c, env| pick(cx, c, env, false)),
            ("max_by", |cx, c, env| pick(cx, c, env, true)),
            ("reach", reach),
            ("text", text),
            ("attr", attr),
            ("data", data),
            ("index", index),
        ]
    }
    fn cached() -> Vec<&'static str> {
        vec!["index"]
    }
}

fn if_(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let cond = cx.arg(c, 0, env);
    match live(&cond).is_empty() {
        false => cx.arg(c, 1, env),
        true => cx.arg(c, 2, env),
    }
}

fn union(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let mut out = Vals::new();
    for i in 0..c.args.len() {
        out.extend(cx.arg(c, i, env));
    }
    settle(out)
}

fn settle(out: Vals) -> Vals {
    let stop = out.contains(&Val::Stop);
    let mut out = dedup(live(&out));
    if out.is_empty() && stop {
        out.push(Val::Stop);
    }
    out
}

fn term_arg(c: &Call, i: usize) -> Option<&Elem> {
    match c.args.get(i) {
        Some(Expr::Term(t)) => Some(t),
        _ => None,
    }
}

fn filter(cx: &mut Cx<'_>, c: &Call, env: &Env, keep: bool) -> Vals {
    let mut a = dedup(live(&cx.arg(c, 0, env)));
    for i in 1..c.args.len() {
        if a.is_empty() {
            break;
        }
        a = match term_arg(c, i).cloned() {
            Some(t) => a
                .into_iter()
                .filter(
                    |v| matches!(v, Val::Node(l) if crate::term::matches(cx, &t, *l, &mut env.clone()) == keep),
                )
                .collect(),
            None => {
                let b = cx.arg(c, i, env);
                a.into_iter().filter(|v| b.contains(v) == keep).collect()
            }
        };
    }
    a
}

fn map(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let mut out = Vals::new();
    for v in live(&cx.arg(c, 0, env)) {
        out.extend(cx.apply(c.args.get(1), env, v.one()));
    }
    settle(out)
}

fn find(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    for v in live(&cx.arg(c, 0, env)) {
        let got = live(&cx.apply(c.args.get(1), env, v.one()));
        if !got.is_empty() {
            return got;
        }
    }
    Vals::new()
}

fn group(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let mut groups: Vec<(String, Vals)> = Vec::new();
    for v in live(&cx.arg(c, 0, env)) {
        for k in cx.apply(c.args.get(1), env, v.one()) {
            let key = cx.text(k).into_owned();
            if key.is_empty() {
                continue;
            }
            match groups.iter_mut().find(|g| g.0 == key) {
                Some(g) if !g.1.contains(&v) => g.1.push(v),
                Some(_) => {}
                None => groups.push((key, v.one())),
            }
        }
    }
    let reduce = match c.args.get(2) {
        Some(Expr::Call(m)) => Some((m.f, m.args.clone())),
        e => lit(cx, e).map(|f| (f, Vec::new())),
    };
    let mut out = Vals::new();
    for (_, g) in groups {
        match &reduce {
            Some((f, args)) => {
                let call = Call {
                    f: *f,
                    args: std::iter::once(Expr::Lit(g))
                        .chain(args.iter().cloned())
                        .collect(),
                    ..Default::default()
                };
                out.extend(cx.eval(&Expr::Call(call.into()), env));
            }
            None => out.extend(g),
        }
    }
    dedup(out)
}

fn only(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let v = dedup(live(&cx.arg(c, 0, env)));
    if v.len() == 1 { v } else { Vals::new() }
}

fn pick(cx: &mut Cx<'_>, c: &Call, env: &Env, max: bool) -> Vals {
    let mut best: Option<(Option<Val>, Val)> = None;
    for v in live(&cx.arg(c, 0, env)) {
        let k = cx.apply(c.args.get(1), env, v.one()).first().copied();
        let better = match best {
            None => true,
            Some((b, _)) => {
                let o = match (k, b) {
                    (Some(Val::Int(x)), Some(Val::Int(y))) => x.cmp(&y),
                    (Some(x), Some(y)) => cx.text(x).into_owned().cmp(&cx.text(y).into_owned()),
                    (x, y) => y.is_some().cmp(&x.is_some()),
                };
                if max { o.is_gt() } else { o.is_lt() }
            }
        };
        if better {
            best = Some((k, v));
        }
    }
    best.map(|b| b.1.one()).unwrap_or_default()
}

fn roots(cx: &mut Cx<'_>, set: &Vals) -> Vec<Loc> {
    let mut out = Vec::new();
    for v in set {
        match v {
            Val::Node(l) | Val::Type(l) => out.push(*l),
            Val::Sym(s) => out.extend(cx.set(*s)),
            _ => {}
        }
    }
    out
}

fn within(cx: &mut Cx<'_>, at: Loc, stop: Option<&Elem>, env: &Env, scoped: bool) -> Vec<Loc> {
    let mut e = env.clone();
    preorder(at, |p, s| {
        e.truncate(env.len());
        let shut = p != at
            && (scoped && cx.run.program.scope_kinds.contains(&cx.node(p).kind())
                || stop.is_some_and(|t| crate::term::matches(cx, t, p, &mut e)));
        if !shut {
            s.extend(cx.node(p).children().map(|k| k.loc()));
        }
    })
}

fn lit(cx: &mut Cx<'_>, e: Option<&Expr>) -> Option<u32> {
    match e {
        Some(Expr::Lit(v)) => v.first().map(|x| intern(&cx.text(*x))),
        _ => None,
    }
}

fn reach(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let from = cx.arg(c, 0, env);
    if term_arg(c, 1).is_some() {
        return lookup(cx, c, env, &from);
    }
    let field = c.named("field").map(|f| lit(cx, Some(f)).unwrap_or(0));
    let step = lit(cx, c.args.get(1)).map_or("", resolve);
    let (lambda, depth, stop) = options(c, field.map_or(usize::MAX, |_| 1));
    let (edge, attr) = step.split_once('.').unwrap_or((step, ""));
    let kind = cx.run.program.edges.iter().position(|e| e == edge);
    let attr_at = |a: &str| cx.run.program.attrs.iter().position(|x| x == a);
    let slot = attr_at(attr).map_or(0, |i| i + 1);
    let without = lit(cx, c.named("without")).and_then(|x| attr_at(resolve(x)));
    let mut level = roots(cx, &from);
    let mut seen: FxHashSet<Loc> = FxHashSet::default();
    let mut out = Vals::new();
    for i in 0..depth {
        let first = i == 0;
        let mut next = Vec::new();
        for s in level {
            if let Some(t) = stop.as_ref().filter(|_| !first)
                && crate::term::matches(cx, t, s, &mut env.clone())
            {
                continue;
            }
            let got: Vec<Loc> = match (field, step, kind) {
                (Some(f), ..) => {
                    let n = cx.node(s);
                    n.children()
                        .filter(|k| k.spec().field == f)
                        .map(|k| k.loc())
                        .collect()
                }
                (_, "parent", _) => cx.node(s).up(1).map(|n| n.loc()).into_iter().collect(),
                (_, "scope", _) => {
                    let mut p = cx.node(s).up(1).map(|n| n.loc());
                    while let Some(l) = p
                        && !cx.run.program.scope_kinds.contains(&cx.node(l).kind())
                        && let Some(u) = cx.node(l).up(1).map(|n| n.loc())
                    {
                        p = Some(u);
                    }
                    p.into_iter().collect()
                }
                (_, "child", _) => cx.node(s).children().map(|k| k.loc()).collect(),
                (_, _, Some(k)) => cx
                    .edges(k as u16, s, slot)
                    .filter(|e| {
                        without.is_none_or(|i| e.attrs.get(i).is_none_or(|v| *v == Val::Stop))
                    })
                    .map(|e| e.other)
                    .collect(),
                _ => Vec::new(),
            };
            next.extend(got.into_iter().filter(|l| seen.insert(*l)));
        }
        if next.is_empty() {
            break;
        }
        let vals: Vals = next.iter().map(|l| Val::Node(*l)).collect();
        match &lambda {
            Some(e) => {
                let got = live(&cx.apply(Some(e), env, vals));
                if !got.is_empty() {
                    return got;
                }
            }
            None => out.extend(vals),
        }
        level = next;
    }
    if lambda.is_some() { Vals::new() } else { out }
}

fn lookup(cx: &mut Cx<'_>, c: &Call, env: &Env, from: &Vals) -> Vals {
    let want = match c.named("key") {
        Some(k) => {
            let v = cx.eval(k, env);
            Some(v.iter().map(|x| intern(&cx.text(*x))).collect::<Vec<_>>())
        }
        None => None,
    };
    let Some(&f) = cx.run.program.scopes[cx.stack.top().scope]
        .names
        .get(&intern("index"))
    else {
        return Vals::new();
    };
    let mut out = Vals::new();
    for v in live(from) {
        let idx = cx.invoke(f, c, env, v);
        let Some(Val::Int(n)) = idx.first() else {
            continue;
        };
        let (all, groups) = idx[1..].split_at(*n as usize);
        match &want {
            None => out.extend_from_slice(all),
            Some(want) => want
                .iter()
                .for_each(|w| out.extend_from_slice(slot(groups, *w))),
        }
    }
    dedup(out)
}

fn slot(groups: &[Val], w: u32) -> &[Val] {
    let int = |v: &Val| if let Val::Int(i) = v { *i as usize } else { 0 };
    let n = groups.first().map_or(0, int);
    let (head, body) = groups[1..].split_at(2 * n);
    let sym = |i: usize| if let Val::Sym(k) = head[2 * i] { k } else { 0 };
    let (mut lo, mut hi) = (0, n);
    while lo < hi {
        let mid = (lo + hi) / 2;
        if sym(mid) < w { lo = mid + 1 } else { hi = mid }
    }
    if lo == n || sym(lo) != w {
        return &[];
    }
    let end = if lo + 1 < n {
        int(&head[2 * lo + 3])
    } else {
        body.len()
    };
    &body[int(&head[2 * lo + 1])..end]
}

fn index(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let Some(t) = term_arg(c, 1) else {
        return Vals::new();
    };
    let keyed = c.named("key").is_some();
    let (mut all, mut map) = (Vals::new(), FxHashMap::<u32, Vec<Loc>>::default());
    let from = cx.arg(c, 0, env);
    for r in roots(cx, &from) {
        let (got, m) = build_index(cx, c, env, r, t, keyed);
        all.extend(got.into_iter().map(Val::Node));
        for (k, ls) in m {
            map.entry(k).or_default().extend(ls);
        }
    }
    let mut groups: Vec<_> = map.into_iter().collect();
    groups.sort_unstable_by_key(|g| g.0);
    let mut out: Vals = std::iter::once(Val::Int(all.len() as i64))
        .chain(all)
        .collect();
    out.push(Val::Int(groups.len() as i64));
    let mut start = 0;
    for (k, ls) in &groups {
        out.extend([Val::Sym(*k), Val::Int(start)]);
        start += ls.len() as i64;
    }
    out.extend(groups.into_iter().flat_map(|g| g.1).map(Val::Node));
    out
}

type Index = (Vec<Loc>, FxHashMap<u32, Vec<Loc>>);

fn options(c: &Call, mut depth: usize) -> (Option<&Expr>, usize, Option<&Elem>) {
    let (mut lambda, mut stop) = (None, None);
    for a in c.args.iter().skip(2) {
        match a {
            Expr::Lambda(..) => lambda = Some(a),
            Expr::Lit(v) => {
                if let Some(Val::Int(n)) = v.first() {
                    depth = *n as usize;
                }
            }
            Expr::Term(t) => stop = Some(&**t),
            _ => {}
        }
    }
    (lambda, depth, stop)
}

fn build_index(cx: &mut Cx<'_>, c: &Call, env: &Env, r: Loc, t: &Elem, keyed: bool) -> Index {
    let by = c.named("by");
    let (_, depth, stop) = options(c, usize::MAX);
    let root = cx.run.program.root;
    let (d, kinds) =
        crate::term::root_path(t, root, &cx.run.program.scopes[cx.stack.top().scope].data);
    let mut all = Vec::new();
    let mut by_key: FxHashMap<u32, Vec<Loc>> = FxHashMap::default();
    for l in within(cx, r, stop, env, depth == 1) {
        let mut e: Env = (env.iter().filter(|x| x.0 != root && c.free.contains(&x.0)))
            .cloned()
            .collect();
        if d > 0 {
            e.push((root, Val::Node(l).one()));
        }
        if kinds
            .as_ref()
            .is_some_and(|k| !k.contains(&cx.node(l).kind()))
            || !(cx.node(l).up(d).map(|n| n.loc()))
                .is_some_and(|a| crate::term::matches(cx, t, a, &mut e))
        {
            continue;
        }
        all.push(l);
        if keyed {
            if !e.iter().any(|x| x.0 == root) {
                e.push((root, Val::Node(l).one()));
            }
            let got = match &by {
                Some(b) => cx.eval(b, &e),
                None => e
                    .iter()
                    .rev()
                    .find(|x| x.0 != root && x.1.len() == 1)
                    .map_or(Val::Node(l).one(), |x| x.1.clone()),
            };
            for g in got {
                let s = intern(&cx.text(g));
                let list = by_key.entry(s).or_default();
                if list.last() != Some(&l) {
                    list.push(l);
                }
            }
        }
    }
    (all, by_key)
}

#[derive(Default)]
struct Regexes(FxHashMap<u32, Arc<Regex>>);

fn regex(cx: &mut Cx<'_>, pattern: &str) -> Arc<Regex> {
    let re = |p: &str| Regex::new(p).map(Arc::new);
    let compile = || re(pattern.trim_matches('"')).unwrap_or_else(|_| re("$^").expect("re"));
    let Regexes(cache) = cx.state::<Regexes>();
    cache.entry(intern(pattern)).or_insert_with(compile).clone()
}

fn text(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = live(&cx.arg(c, 0, env));
    let (op, a, b) = (sym(cx, c, 1, env), sym(cx, c, 2, env), sym(cx, c, 3, env));
    let re = matches!(op, "regex" | "match").then(|| regex(cx, a));
    let sym = |t: &str| (!t.is_empty()).then(|| Val::Sym(intern(t)));
    let (mut out, mut parts) = (Vals::new(), String::new());
    for v in input {
        let s = cx.text(v);
        match (op, &re) {
            ("", _) => out.extend(sym(&s)),
            ("join", _) if !s.is_empty() => {
                parts += if parts.is_empty() { "" } else { a };
                parts += &s;
            }
            ("regex", Some(re)) => out.extend(sym(&re.replace_all(&s, b))),
            ("match", Some(re)) if re.is_match(&s) => out.push(v),
            ("lower", _) => out.extend(sym(&s.to_lowercase())),
            ("length", _) => out.push(Val::Int(s.len() as i64)),
            ("strip", _) => out.extend(sym(s.strip_prefix(a).unwrap_or(&s))),
            ("split", _) => out.extend(s.split(a).filter_map(sym)),
            _ => {}
        }
    }
    out.extend(sym(&parts));
    if matches!(op, "match" | "length") {
        out
    } else {
        dedup(out)
    }
}

fn attr(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = live(&cx.arg(c, 0, env));
    let tag = c.named("tag").map(|e| lit(cx, Some(e)).unwrap_or(0));
    let name = if tag.is_none() {
        sym(cx, c, 1, env)
    } else {
        ""
    };
    let mut out = Vals::new();
    for v in input {
        let Some(l) = v.loc() else { continue };
        let n = cx.node(l);
        let s = n.spec();
        let got = match (tag, name) {
            (Some(t), _) => n.tag(t),
            (_, "kind") => Some(Val::Sym(s.kind)),
            (_, "text") => (!n.text().is_empty()).then(|| Val::sym(n.text())),
            (_, "start_line") => Some(Val::Int(n.tree.position(s.start, false)[0])),
            (_, "end_line") => Some(Val::Int(n.tree.position(s.end, true)[0])),
            (_, "start_col") => Some(Val::Int(n.tree.position(s.start, false)[1])),
            (_, "end_col") => Some(Val::Int(n.tree.position(s.end, true)[1])),
            (_, "start_byte") => Some(Val::Int(s.start as i64)),
            (_, "end_byte") => Some(Val::Int(s.end as i64)),
            (_, "id") => Some(Val::Int(l.node as i64)),
            (_, "ref") => Some(Val::sym(&format!("{}:{}", l.tree, l.node))),
            (_, "tree") => Some(Val::sym(&n.tree.name.clone())),
            (_, "span") => Some(Val::sym(&format!("{}:{}", s.start, s.end))),
            (_, "sibling") => n.parent().map(|p| {
                let i = p
                    .children()
                    .take_while(|k| k.id != l.node)
                    .filter(|k| k.spec().flags & NAMED_FLAG != 0)
                    .count();
                Val::Int(i as i64)
            }),
            _ => None,
        };
        out.extend(got);
    }
    dedup(out)
}

fn data(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let name = intern(sym(cx, c, 0, env));
    let data = &cx.run.program.scopes[cx.stack.top().scope].data;
    data.get(&name).cloned().unwrap_or_default()
}
