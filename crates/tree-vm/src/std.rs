use regex::Regex;

use crate::base::{Loc, Val, Vals, dedup, intern, live};
use crate::eval::{Call, Cx, Expr, Module, Native};
use crate::store::Block;
use crate::term::{Elem, Env};

pub struct Std;

impl Module for Std {
    const NAME: &'static str = "std";
    fn functions() -> Vec<(&'static str, Native)> {
        vec![
            ("if", if_),
            ("union", union),
            ("intersect", intersect),
            ("difference", difference),
            ("map", map),
            ("find", find),
            ("group", group),
            ("count", count),
            ("min_by", min_by),
            ("max_by", max_by),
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
    let a = live(&cx.arg(c, 0, env));
    if let Some(t) = term_arg(c, 1) {
        let t = t.clone();
        return a
            .into_iter()
            .filter(|v| match v {
                Val::Node(l) => {
                    let mut e = env.clone();
                    cx.matches(&t, *l, &mut e) == keep
                }
                _ => !keep,
            })
            .collect();
    }
    let b = cx.arg(c, 1, env);
    let bt: Vec<String> = b.iter().map(|x| cx.text(*x)).collect();
    a.into_iter()
        .filter(|v| {
            let hit = b.contains(v) || (!matches!(v, Val::Node(_)) && bt.contains(&cx.text(*v)));
            hit == keep
        })
        .collect()
}

fn intersect(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    filter(cx, c, env, true)
}

fn difference(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    filter(cx, c, env, false)
}

fn map(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let mut out = Vals::new();
    for v in live(&cx.arg(c, 0, env)) {
        out.extend(cx.apply(c, 1, env, v.one()));
    }
    let stop = out.contains(&Val::Stop);
    let mut out = dedup(live(&out));
    if out.is_empty() && stop {
        out.push(Val::Stop);
    }
    out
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
    let set = live(&cx.arg(c, 0, env));
    if c.args.len() < 2 {
        return set;
    }
    let mut groups: Vec<(String, Vals)> = Vec::new();
    for v in set {
        let k = cx.apply(c, 1, env, v.one());
        let key = k
            .iter()
            .map(|x| cx.text(*x))
            .collect::<Vec<_>>()
            .join("\u{0}");
        match groups.iter_mut().find(|g| g.0 == key) {
            Some(g) => g.1.push(v),
            None => groups.push((key, v.one())),
        }
    }
    let mut out = Vals::new();
    for (_, g) in groups {
        match c.args.get(2) {
            Some(Expr::Lit(_)) => {
                if g.len() == 1 {
                    out.extend(g);
                }
            }
            Some(Expr::Call(m)) => {
                let max = m.f == intern("max_by");
                let Some(f) = m.args.first() else { continue };
                out.extend(pick(cx, g, f, env, max));
            }
            _ => out.push(g[0]),
        }
    }
    out
}

fn count(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    Val::Int(live(&cx.arg(c, 0, env)).len() as i64).one()
}

fn best(cx: &mut Cx<'_>, c: &Call, env: &Env, max: bool) -> Vals {
    let set = live(&cx.arg(c, 0, env));
    match c.args.get(1) {
        Some(f) => pick(cx, set, &f.clone(), env, max),
        None => Vals::new(),
    }
}

fn pick(cx: &mut Cx<'_>, set: Vals, f: &Expr, env: &Env, max: bool) -> Vals {
    let mut best: Option<(String, i64, Val)> = None;
    for v in set {
        let k = cx.apply_expr(f, env, v.one());
        let Some(k) = k.first().copied() else {
            continue;
        };
        let t = cx.text(k);
        let n = t.parse::<i64>().unwrap_or(0);
        let better = match &best {
            None => true,
            Some((bt, bn, _)) => {
                let ord = n.cmp(bn).then(t.cmp(bt));
                if max { ord.is_gt() } else { ord.is_lt() }
            }
        };
        if better {
            best = Some((t, n, v));
        }
    }
    best.map(|b| b.2.one()).unwrap_or_default()
}

fn min_by(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    best(cx, c, env, false)
}

fn max_by(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    best(cx, c, env, true)
}

fn roots(cx: &mut Cx<'_>, set: &Vals) -> Vec<Loc> {
    let mut out = Vec::new();
    for v in set {
        match v {
            Val::Node(l) => out.push(*l),
            Val::Sym(s) => {
                let sees = &cx.program.scopes[cx.scope].sees;
                for (i, f) in cx.store.files.iter().enumerate() {
                    if f.set == *s && sees.contains(&f.scope) {
                        out.push(Loc {
                            tree: i as u32,
                            node: f.tree.root,
                        });
                    }
                }
                for i in 0..out.len() {
                    cx.read(Block::Tree(out[i].tree));
                }
            }
            _ => {}
        }
    }
    out
}

fn descendants(cx: &mut Cx<'_>, at: Loc, stop: Option<&Elem>, env: &Env, out: &mut Vec<Loc>) {
    within(cx, at, stop, env, out, usize::MAX)
}

fn within(
    cx: &mut Cx<'_>,
    at: Loc,
    stop: Option<&Elem>,
    env: &Env,
    out: &mut Vec<Loc>,
    depth: usize,
) {
    if depth == 0 {
        return;
    }
    let kids: Vec<u32> = cx.node(at).tree.nodes[at.node as usize].kids.clone();
    for k in kids {
        let l = Loc {
            tree: at.tree,
            node: k,
        };
        out.push(l);
        if let Some(t) = stop {
            let mut e = env.clone();
            if cx.matches(t, l, &mut e) {
                continue;
            }
        }
        within(cx, l, stop, env, out, depth - 1);
    }
}

fn reach(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let from = cx.arg(c, 0, env);
    if let Some(f) = cx.named(c, "field") {
        let f = match f {
            Expr::Lit(v) => v.first().map(|x| cx.text(*x)).unwrap_or_default(),
            _ => String::new(),
        };
        let f = intern(&f);
        let mut out = Vals::new();
        for l in roots(cx, &from) {
            let n = cx.node(l);
            out.extend(
                n.children()
                    .filter(|k| k.field() == f)
                    .map(|k| Val::Node(k.loc())),
            );
        }
        return out;
    }
    if let Some(t) = term_arg(c, 1).cloned() {
        return lookup(cx, c, env, &from, &t);
    }
    let step = match c.args.get(1) {
        Some(Expr::Lit(v)) => v.first().map(|x| cx.text(*x)).unwrap_or_default(),
        _ => String::new(),
    };
    let limit = c.args.get(2);
    let edge = step.split('.').next().unwrap_or_default().to_owned();
    let kind = cx.program.edges.iter().position(|e| *e == edge);
    let without = cx.named(c, "without").is_some();
    let starts = roots(cx, &from);
    let mut out: Vec<Loc> = Vec::new();
    match (step.as_str(), kind) {
        ("scope", _) => {
            for s in starts {
                let mut cur = s;
                while let Some(p) = cx.parent(cur) {
                    cur = p;
                    if cx.program.scope_kinds.contains(&cx.node(p).kind()) {
                        break;
                    }
                }
                if cur != s {
                    out.push(cur);
                }
            }
        }
        ("parent", _) => {
            for s in starts {
                let mut chain = Vec::new();
                let mut cur = s;
                while let Some(p) = cx.parent(cur) {
                    chain.push(p);
                    cur = p;
                }
                match limit {
                    Some(Expr::Lit(v)) if matches!(v.first(), Some(Val::Int(_))) => {
                        let Some(Val::Int(n)) = v.first() else {
                            unreachable!()
                        };
                        out.extend(chain.into_iter().skip(*n as usize - 1).take(1));
                    }
                    Some(e @ Expr::Lambda(..)) => {
                        let e = e.clone();
                        for p in chain {
                            let got = live(&cx.apply_expr(&e, env, Val::Node(p).one()));
                            if !got.is_empty() {
                                return got;
                            }
                        }
                        return Vals::new();
                    }
                    _ => out.extend(chain),
                }
            }
        }
        ("child", _) => {
            for s in starts {
                match limit {
                    Some(Expr::Lit(v)) if matches!(v.first(), Some(Val::Int(1))) => {
                        let kids = cx.node(s).tree.nodes[s.node as usize].kids.clone();
                        out.extend(kids.into_iter().map(|k| Loc {
                            tree: s.tree,
                            node: k,
                        }));
                    }
                    Some(Expr::Term(t)) => {
                        let t = t.clone();
                        descendants(cx, s, Some(&t), env, &mut out)
                    }
                    _ => descendants(cx, s, None, env, &mut out),
                }
            }
        }
        (_, Some(k)) => {
            let site = step.contains('.');
            for s in starts {
                let from = if site { cx.owner(s) } else { s };
                for e in cx.edges(k as u16, from, false) {
                    if (without && e.resolution != 0) || (site && e.site != Some(s)) {
                        continue;
                    }
                    out.push(e.other);
                }
            }
        }
        _ => {}
    }
    let mut v = Vals::new();
    for l in out {
        if !v.contains(&Val::Node(l)) {
            v.push(Val::Node(l));
        }
    }
    v
}

fn lookup(cx: &mut Cx<'_>, c: &Call, env: &Env, from: &Vals, t: &Elem) -> Vals {
    let key = match cx.named(c, "key") {
        Some(k) => {
            let v = cx.eval(&k, env);
            Some(v.iter().map(|x| cx.text(*x)).collect::<Vec<_>>())
        }
        None => None,
    };
    let by = cx.named(c, "by");
    let mut depth = usize::MAX;
    let mut stop = None;
    for a in &c.args[2..] {
        match a {
            Expr::Lit(v) => {
                if let Some(Val::Int(n)) = v.first() {
                    depth = *n as usize;
                }
            }
            Expr::Term(t) => stop = Some((**t).clone()),
            _ => {}
        }
    }
    let mut out = Vals::new();
    for r in roots(cx, from) {
        let mut all = vec![r];
        within(cx, r, stop.as_ref(), env, &mut all, depth);
        for l in all {
            let mut e = env.clone();
            e.retain(|x| x.0 != cx.program.root);
            if !cx.matches(t, l, &mut e) {
                continue;
            }
            if let Some(want) = &key {
                if !e.iter().any(|x| x.0 == cx.program.root) {
                    e.push((cx.program.root, Val::Node(l).one()));
                }
                let got = match &by {
                    Some(b) => cx.eval(b, &e),
                    None => e
                        .iter()
                        .rev()
                        .find(|x| x.0 != cx.program.root && x.1.len() == 1)
                        .map_or(Val::Node(l).one(), |x| x.1.clone()),
                };
                let got: Vec<String> = got.iter().map(|x| cx.text(*x)).collect();
                if !got.iter().any(|g| want.contains(g)) {
                    continue;
                }
            }
            let hit = term_root(&e, cx.program.root).unwrap_or(l);
            out.push(Val::Node(hit));
        }
    }
    dedup(out)
}

fn term_root(e: &Env, root: u32) -> Option<Loc> {
    crate::term::get(e, root).and_then(|v| v.first().and_then(|x| x.loc()))
}

fn regex(s: &str) -> Regex {
    Regex::new(s.trim_matches('"')).unwrap_or_else(|_| Regex::new("$^").expect("regex"))
}

fn text(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = live(&cx.arg(c, 0, env));
    let op = cx.sym(c, 1, env);
    let strs: Vec<String> = input.iter().map(|v| cx.text(*v)).collect();
    let arg = |cx: &mut Cx<'_>, i: usize| {
        let v = cx.arg(c, i, env);
        v.first().map(|x| cx.text(*x)).unwrap_or_default()
    };
    let syms = |v: Vec<String>| {
        v.into_iter()
            .map(|s| Val::Sym(intern(&s)))
            .collect::<Vals>()
    };
    match op.as_str() {
        "" => syms(strs),
        "join" => {
            let sep = arg(cx, 2);
            if strs.is_empty() {
                Vals::new()
            } else {
                syms(vec![strs.join(&sep)])
            }
        }
        "regex" => {
            let re = regex(&arg(cx, 2));
            let rep = arg(cx, 3);
            syms(
                strs.iter()
                    .map(|s| re.replace_all(s, rep.as_str()).into_owned())
                    .collect(),
            )
        }
        "match" => {
            let re = regex(&arg(cx, 2));
            input
                .into_iter()
                .zip(strs)
                .filter(|(_, s)| re.is_match(s))
                .map(|(v, _)| v)
                .collect()
        }
        "lower" => syms(strs.iter().map(|s| s.to_lowercase()).collect()),
        "length" => strs
            .iter()
            .map(|s| Val::Int(s.chars().count() as i64))
            .collect(),
        "count" => Val::Int(strs.len() as i64).one(),
        "strip" => {
            let p = arg(cx, 2);
            syms(
                strs.iter()
                    .map(|s| s.strip_prefix(p.as_str()).unwrap_or(s).to_owned())
                    .collect(),
            )
        }
        "split" => {
            let sep = arg(cx, 2);
            syms(
                strs.iter()
                    .flat_map(|s| s.split(sep.as_str()).map(str::to_owned).collect::<Vec<_>>())
                    .collect(),
            )
        }
        "regex_loop" => {
            let re = regex(&arg(cx, 2));
            let rep = arg(cx, 3);
            let mut out = Vec::new();
            for mut s in strs {
                loop {
                    let n = re.replace_all(&s, rep.as_str()).into_owned();
                    if n == s {
                        break;
                    }
                    s = n;
                }
                out.push(s);
            }
            syms(out)
        }
        _ => Vals::new(),
    }
}

fn attr(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = live(&cx.arg(c, 0, env));
    let tag = cx.named(c, "tag").map(|e| match e {
        Expr::Lit(v) => v
            .first()
            .map(|x| match x {
                Val::Sym(s) => *s,
                _ => 0,
            })
            .unwrap_or(0),
        _ => 0,
    });
    let name = if tag.is_none() {
        cx.sym(c, 1, env)
    } else {
        String::new()
    };
    let mut out = Vals::new();
    for v in input {
        let Val::Node(l) = v else { continue };
        let n = cx.node(l);
        let s = n.spec();
        let got = match (tag, name.as_str()) {
            (Some(t), _) => n.tag(t),
            (_, "kind") => Some(Val::Sym(s.kind)),
            (_, "text") => Some(Val::sym(n.text())),
            (_, "start_line") => Some(Val::Int(s.start_row as i64)),
            (_, "end_line") => Some(Val::Int(s.end_row as i64)),
            (_, "start_col") => Some(Val::Int(s.start_col as i64)),
            (_, "end_col") => Some(Val::Int(s.end_col as i64)),
            (_, "start_byte") => Some(Val::Int(s.start as i64)),
            (_, "end_byte") => Some(Val::Int(s.end as i64)),
            (_, "id") => Some(Val::Int(l.node as i64)),
            (_, "ref") => Some(Val::Int(((l.tree as i64) << 32) | l.node as i64)),
            (_, "tree") => Some(Val::sym(&n.tree.name.clone())),
            (_, "span") => Some(Val::sym(&format!("{}-{}", s.start, s.end))),
            (_, "sibling") => n.parent().map(|p| {
                let i = p
                    .children()
                    .take_while(|k| k.id != l.node)
                    .filter(|k| k.kind() == s.kind)
                    .count();
                Val::Int(i as i64)
            }),
            _ => None,
        };
        out.extend(got);
    }
    out
}

fn data(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let name = cx.sym(c, 0, env);
    cx.data(intern(&name)).into_iter().map(Val::Sym).collect()
}
