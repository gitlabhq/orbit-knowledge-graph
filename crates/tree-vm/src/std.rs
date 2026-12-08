use regex::Regex;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::{Loc, Val, Vals, dedup, intern, live, preorder, resolve};
use crate::eval::{Cx, Module, Native};
use crate::run::Outcome;
use crate::store::{Block, Extra, Key};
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
        ]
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
        out.extend(cx.apply(c, 1, env, v.one()));
    }
    settle(out)
}

fn find(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    for v in live(&cx.arg(c, 0, env)) {
        let got = live(&cx.apply(c, 1, env, v.one()));
        if !got.is_empty() {
            return got;
        }
    }
    Vals::new()
}

fn group(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let mut groups: Vec<(String, Vals)> = Vec::new();
    for v in live(&cx.arg(c, 0, env)) {
        for k in cx.apply(c, 1, env, v.one()) {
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
        let k = cx.apply(c, 1, env, v.one()).first().copied();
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
            Val::Sym(s) => {
                let sees = &cx.program.scopes[cx.scope].sees;
                for (i, f) in cx.store.files.iter().enumerate() {
                    if f.set == *s && sees.contains(&f.scope) {
                        out.push(Loc::new(i, f.tree.root));
                    }
                }
            }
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
            && (scoped && cx.program.scope_kinds.contains(&cx.node(p).kind())
                || stop.is_some_and(|t| crate::term::matches(cx, t, p, &mut e)));
        if !shut {
            s.extend(cx.node(p).children().map(|k| k.loc()));
        }
    })
}

fn lit(cx: &mut Cx<'_>, e: Option<&Expr>) -> Option<u32> {
    match e {
        Some(Expr::Lit(v)) => v.first().map(|x| cx.symbol(*x)),
        _ => None,
    }
}

fn reach(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let from = cx.arg(c, 0, env);
    if let Some(t) = term_arg(c, 1) {
        return lookup(cx, c, env, &from, t);
    }
    let field = cx.named(c, "field").map(|f| lit(cx, Some(f)).unwrap_or(0));
    let step = lit(cx, c.args.get(1)).map_or("", resolve);
    let (lambda, depth, stop) = options(c, field.map_or(usize::MAX, |_| 1));
    let (edge, attr) = step.split_once('.').unwrap_or((step, ""));
    let kind = cx.program.edges.iter().position(|e| e == edge);
    let attr_at = |a: &str| cx.program.attrs.iter().position(|x| x == a);
    let slot = attr_at(attr).map_or(0, |i| i + 1);
    let without = lit(cx, cx.named(c, "without")).and_then(|x| attr_at(resolve(x)));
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
                (_, "parent", _) => cx.up(s, 1).into_iter().collect(),
                (_, "scope", _) => cx.up(s, 1).into_iter().map(|p| cx.owner(p)).collect(),
                (_, "child", _) => cx.node(s).children().map(|k| k.loc()).collect(),
                (_, _, Some(k)) => cx
                    .edges(k as u16, s, slot)
                    .into_iter()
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
                let got = live(&cx.apply_expr(e, env, vals));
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

fn lookup(cx: &mut Cx<'_>, c: &Call, env: &Env, from: &Vals, t: &Elem) -> Vals {
    let key = match cx.named(c, "key") {
        Some(k) => {
            let v = cx.eval(k, env);
            Some(v.iter().map(|x| cx.symbol(*x)).collect::<Vec<_>>())
        }
        None => None,
    };
    let root = cx.program.root;
    let mut out = Vals::new();
    for v in live(from) {
        let mut args = vec![
            Val::Int(c as *const Call as i64),
            v,
            Val::Int(cx.scope as i64),
        ];
        for (name, vals) in env.iter().filter(|x| x.0 != root && c.free.contains(&x.0)) {
            args.push(Val::Sym(*name));
            args.extend(vals.iter().copied());
            args.push(Val::Stop);
        }
        let size = args.len();
        let id = Key(u32::MAX, args.into());
        let timer = cx.timer();
        let hit = cx
            .store
            .cache
            .get(id.0, &id.1)
            .filter(|&r| cx.store.valid(r));
        let rid = hit.unwrap_or_else(|| {
            cx.frame();
            let steps = cx.steps;
            let (mut vals, mut map) = (Vals::new(), FxHashMap::<u32, Vec<Loc>>::default());
            for r in roots(cx, &v.one()) {
                let (all, m) = build_index(cx, c, env, r, t, key.is_some());
                vals.extend(all.into_iter().map(Val::Node));
                for (k, ls) in m {
                    map.entry(k).or_default().extend(ls);
                }
            }
            let mut deps = cx.reads.pop().unwrap_or_default();
            if let Val::Sym(s) = v {
                let files = &cx.store.files;
                let r = &mut deps.reads;
                r.retain(|b, _| !matches!(b, Block::Tree(t) if files[*t as usize].set == s));
                r.insert(Block::Set(s), cx.store.version(Block::Set(s)));
            }
            let extra = Some(Box::new(Extra {
                map,
                ..Default::default()
            }));
            let id = cx
                .store
                .cache
                .insert(id, vals, &mut deps, extra, cx.steps - steps + 1);
            cx.spare.push(deps);
            id
        });
        cx.depend(rid);
        let row = &cx.store.cache.rows[rid as usize].as_deref().expect("row");
        let before = out.len();
        match &key {
            None => out.extend(row.vals.iter().copied()),
            Some(want) => {
                for w in want {
                    out.extend(
                        row.extra
                            .iter()
                            .flat_map(|x| x.map.get(w))
                            .flatten()
                            .map(|l| Val::Node(*l)),
                    );
                }
            }
        }
        let outcome = hit.map_or(Outcome::Miss, |_| Outcome::Hit);
        let sizes = [size, row.reads.len(), out.len() - before, 1, 0];
        cx.observe(timer, resolve(c.f), sizes, outcome, rid);
    }
    dedup(out)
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
    let by = cx.named(c, "by");
    let (_, depth, stop) = options(c, usize::MAX);
    let root = cx.program.root;
    let (d, kinds) = crate::term::root_path(t, root, &cx.program.scopes[cx.scope].data);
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
            || !(cx.up(l, d)).is_some_and(|a| crate::term::matches(cx, t, a, &mut e))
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
                let s = cx.symbol(g);
                let list = by_key.entry(s).or_default();
                if list.last() != Some(&l) {
                    list.push(l);
                }
            }
        }
    }
    (all, by_key)
}

fn regex(cx: &mut Cx<'_>, c: &Call, env: &Env) -> std::sync::Arc<Regex> {
    let s = cx.sym(c, 2, env);
    let re = |p: &str| Regex::new(p).map(std::sync::Arc::new);
    let key = Key(u32::MAX, [Val::Sym(intern(s))].into());
    let hit = cx.store.cache.get(key.0, &key.1);
    let row = hit.and_then(|id| cx.store.cache.rows[id as usize].as_deref());
    if let Some(r) = row.and_then(|r| r.extra.as_ref()?.regex.clone()) {
        return r;
    }
    let regex = re(s.trim_matches('"')).unwrap_or_else(|_| re("$^").expect("re"));
    let extra = Box::new(Extra {
        regex: Some(regex.clone()),
        ..Default::default()
    });
    let mut deps = Default::default();
    (cx.store.cache).insert(key, Vals::new(), &mut deps, Some(extra), 1);
    regex
}

fn text(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = live(&cx.arg(c, 0, env));
    let (op, a, b) = (cx.sym(c, 1, env), cx.sym(c, 2, env), cx.sym(c, 3, env));
    let re = matches!(op, "regex" | "match").then(|| regex(cx, c, env));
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
    let tag = cx.named(c, "tag").map(|e| lit(cx, Some(e)).unwrap_or(0));
    let name = if tag.is_none() { cx.sym(c, 1, env) } else { "" };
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
    let name = intern(cx.sym(c, 0, env));
    let data = &cx.program.scopes[cx.scope].data;
    data.get(&name).cloned().unwrap_or_default()
}
