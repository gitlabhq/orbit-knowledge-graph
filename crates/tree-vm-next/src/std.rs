use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::Arc;

use regex::Regex;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::eval::{Cx, Native};
use crate::index::{lookup, options};
use crate::ir::{Call, Elem, Env, Expr};
use crate::store::DepKey;
use crate::tree::{NAMED_FLAG, NONE};
use crate::val::{Loc, Val, Vals, dedup, intern, live, resolve};

pub fn builtins() -> Vec<(&'static str, Native)> {
    vec![
        ("edge", edge),
        ("emit", emit),
        ("parse", parse),
        ("with", |cx, c, env| {
            let v = live(cx.arg(c, 0, env));
            if v.is_empty() {
                Vals::new()
            } else {
                cx.apply(c.args.get(1), env, v)
            }
        }),
        ("if", |cx, c, env| {
            let i = if cx.arg(c, 0, env).iter().all(|v| *v == Val::Stop) {
                2
            } else {
                1
            };
            cx.arg(c, i, env)
        }),
        ("union", |cx, c, env| {
            let mut out = Vals::new();
            (0..c.args.len()).for_each(|i| out.extend(cx.arg(c, i, env)));
            settle(out)
        }),
        ("intersect", |cx, c, env| filter(cx, c, env, true)),
        ("difference", |cx, c, env| filter(cx, c, env, false)),
        ("map", |cx, c, env| {
            let mut out = Vals::new();
            for v in live(cx.arg(c, 0, env)) {
                out.extend(cx.apply(c.args.get(1), env, v.one()));
            }
            settle(out)
        }),
        ("find", |cx, c, env| {
            for v in live(cx.arg(c, 0, env)) {
                let got = live(cx.apply(c.args.get(1), env, v.one()));
                if !got.is_empty() {
                    return got;
                }
            }
            Vals::new()
        }),
        ("group", group),
        ("count", |cx, c, env| {
            Val::Int(live(cx.arg(c, 0, env)).len() as i64).one()
        }),
        ("only", |cx, c, env| {
            let v = dedup(live(cx.arg(c, 0, env)));
            if v.len() == 1 { v } else { Vals::new() }
        }),
        ("min_by", |cx, c, env| pick(cx, c, env, false)),
        ("max_by", |cx, c, env| pick(cx, c, env, true)),
        ("reach", reach),
        ("text", text),
        ("attr", attr),
        ("data", |cx, c, env| {
            cx.program.scopes[cx.scope]
                .data
                .get(&intern(cx.sym(c, 0, env)))
                .cloned()
                .unwrap_or_default()
        }),
    ]
}

fn settle(out: Vals) -> Vals {
    let stop = out.contains(&Val::Stop);
    let mut out = dedup(live(out));
    if out.is_empty() && stop {
        out.push(Val::Stop);
    }
    out
}

fn term_arg(c: &Call, i: usize) -> Option<&Arc<Elem>> {
    match c.args.get(i) {
        Some(Expr::Term(t)) => Some(t),
        _ => None,
    }
}

fn lit(cx: &mut Cx<'_>, e: Option<&Expr>) -> Option<u32> {
    match e {
        Some(Expr::Lit(v)) => v.first().map(|x| cx.symbol(*x)),
        _ => None,
    }
}

fn edge(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let kind = cx.sym(c, 0, env);
    let Some(k) = cx.program.edges.iter().position(|e| e == kind) else {
        return Val::Stop.one();
    };
    let from = live(cx.arg(c, 1, env));
    if from.is_empty() {
        return Val::Stop.one();
    }
    let to = live(cx.arg(c, 2, env));
    if to.is_empty() {
        return Val::Stop.one();
    }
    for t in &to {
        let Some(tl) = t.loc() else { continue };
        let mut rows: SmallVec<[SmallVec<[Val; 4]>; 2]> = smallvec::smallvec![SmallVec::new()];
        for name in &cx.program.attrs {
            let mut vals = live(cx.apply(c.named(name), env, t.one()));
            if vals.is_empty() {
                vals.push(Val::Stop);
            }
            rows = rows
                .iter()
                .flat_map(|r| {
                    vals.iter().map(move |&v| {
                        let mut n = r.clone();
                        n.push(v);
                        n
                    })
                })
                .collect();
        }
        for fl in from.iter().filter_map(|f| f.loc()) {
            rows.iter().for_each(|r| cx.link(k as u16, fl, tl, r));
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let (was, bm, sm) = (
        std::mem::replace(&mut cx.s.in_emit, true),
        cx.s.tmp_buf.len(),
        cx.s.tmp_spans.len(),
    );
    for v in live(cx.arg(c, 0, env)) {
        cx.write_out(v);
    }
    cx.s.tmp_buf.truncate(bm);
    cx.s.tmp_spans.truncate(sm);
    cx.s.in_emit = was;
    Val::Stop.one()
}

fn parse(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let (at, grammar) = (live(cx.arg(c, 0, env)), cx.sym(c, 1, env));
    for v in at {
        if let Some(l) = v.loc() {
            let text = cx.text(v).into_owned();
            cx.s.mounts.push((l, text, grammar.to_owned()));
        }
    }
    Val::Stop.one()
}

fn filter(cx: &mut Cx<'_>, c: &Call, env: &mut Env, keep: bool) -> Vals {
    let mut a = dedup(live(cx.arg(c, 0, env)));
    for i in 1..c.args.len() {
        if a.is_empty() {
            break;
        }
        a = match term_arg(c, i) {
            Some(t) => {
                let mark = env.len();
                a.into_iter()
                    .filter(|v| {
                        env.truncate(mark);
                        let ok = matches!(v, Val::Node(l) if cx.matches(t, *l, env) == keep);
                        env.truncate(mark);
                        ok
                    })
                    .collect()
            }
            None => {
                let b = cx.arg(c, i, env);
                if b.len() > 16 {
                    let s: FxHashSet<Val> = b.iter().copied().collect();
                    a.into_iter().filter(|v| s.contains(v) == keep).collect()
                } else {
                    a.into_iter().filter(|v| b.contains(v) == keep).collect()
                }
            }
        };
    }
    a
}

fn group(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let mut groups: Vec<(String, Vals)> = Vec::new();
    for v in live(cx.arg(c, 0, env)) {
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
        Some(Expr::Call(m)) => Some((m.f, m.args.as_slice())),
        e => lit(cx, e).map(|f| (f, [].as_slice())),
    };
    let mut out = Vals::new();
    for (_, g) in groups {
        match reduce {
            Some((f, extra)) => {
                let args = std::iter::once(Expr::Lit(g))
                    .chain(extra.iter().cloned())
                    .collect();
                out.extend(
                    cx.eval(
                        &Expr::Call(
                            Call {
                                f,
                                args,
                                ..Default::default()
                            }
                            .into(),
                        ),
                        env,
                    ),
                );
            }
            None => out.extend(g),
        }
    }
    dedup(out)
}

fn pick(cx: &mut Cx<'_>, c: &Call, env: &mut Env, max: bool) -> Vals {
    let mut best: Option<(Option<Val>, Val)> = None;
    for v in live(cx.arg(c, 0, env)) {
        let k = cx.apply(c.args.get(1), env, v.one()).first().copied();
        let better = best.is_none_or(|(b, _)| {
            let o = match (k, b) {
                (Some(Val::Int(x)), Some(Val::Int(y))) => x.cmp(&y),
                (Some(Val::Sym(x)), Some(y)) => resolve(x).cmp(&cx.text(y)),
                (Some(x), Some(Val::Sym(y))) => cx.text(x).as_ref().cmp(resolve(y)),
                (Some(x), Some(y)) => cx.text(x).into_owned().as_str().cmp(&cx.text(y)),
                (x, y) => y.is_some().cmp(&x.is_some()),
            };
            if max { o.is_gt() } else { o.is_lt() }
        });
        if better {
            best = Some((k, v));
        }
    }
    best.map(|b| b.1.one()).unwrap_or_default()
}

fn reach(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let from = cx.arg(c, 0, env);
    if let Some(t) = term_arg(c, 1) {
        cx.s.steps += 6;
        return lookup(cx, c, env, &from, t);
    }
    let field = c.named("field").map(|f| lit(cx, Some(f)).unwrap_or(0));
    let step = lit(cx, c.args.get(1)).map_or("", resolve);
    let (lam, depth, stop) = options(c, field.map_or(usize::MAX, |_| 1));
    let (edge, attr) = step.split_once('.').unwrap_or((step, ""));
    let kind = cx.program.edges.iter().position(|e| e == edge);
    if kind.is_some() || step == "scope" {
        cx.s.steps += 6;
    }
    let attr_at = |a: &str| cx.program.attrs.iter().position(|x| x == a);
    let slot = attr_at(attr).map_or(0, |i| i + 1);
    let without = lit(cx, c.named("without")).and_then(|x| attr_at(resolve(x)));
    let (mut level, mut seen, mut out, mark) = (
        cx.roots(&from),
        FxHashSet::default(),
        Vals::new(),
        env.len(),
    );
    for i in 0..depth {
        let mut next = Vec::new();
        for s in level {
            if i > 0
                && stop.is_some_and(|t| {
                    let hit = cx.matches(t, s, env);
                    env.truncate(mark);
                    hit
                })
            {
                continue;
            }
            let got: Vec<Loc> = match (field, step, kind) {
                (Some(_), ..) | (_, "child", _) => {
                    cx.read_key(DepKey::Tree(s.tree));
                    let t = cx.tree(s.tree);
                    t.kids(s.node)
                        .filter(|&k| field.is_none_or(|f| t.nodes[k as usize].spec.field == f))
                        .map(|k| Loc::new(s.tree, k))
                        .collect()
                }
                (_, "parent" | "scope", _) => cx
                    .up(s, 1)
                    .into_iter()
                    .map(|p| if step == "scope" { cx.owner(p) } else { p })
                    .collect(),
                (_, _, Some(k)) => cx
                    .edges(k as u16, s, slot)
                    .into_iter()
                    .filter(|(_, attrs)| {
                        without.is_none_or(|w| attrs.get(w).is_none_or(|v| *v == Val::Stop))
                    })
                    .map(|(to, _)| to)
                    .collect(),
                _ => Vec::new(),
            };
            next.extend(got.into_iter().filter(|l| seen.insert(*l)));
        }
        if next.is_empty() {
            break;
        }
        let vals: Vals = next.iter().map(|&l| Val::Node(l)).collect();
        match lam {
            Some(e) => {
                let got = live(cx.apply(Some(e), env, vals));
                if !got.is_empty() {
                    return got;
                }
            }
            None => out.extend(vals),
        }
        level = next;
    }
    if lam.is_some() { Vals::new() } else { out }
}

fn with_regex<R>(pat: &str, f: impl FnOnce(&Regex) -> R) -> R {
    thread_local! {
        static CACHE: RefCell<FxHashMap<u32, Regex>> = RefCell::default();
    }
    let key = intern(pat);
    CACHE.with(|c| {
        let mut map = c.borrow_mut();
        let re = map.entry(key).or_insert_with(|| {
            Regex::new(pat.trim_matches('"')).unwrap_or_else(|_| Regex::new("$^").expect("re"))
        });
        f(re)
    })
}

fn text(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let (input, op, a, b) = (
        live(cx.arg(c, 0, env)),
        cx.sym(c, 1, env),
        cx.sym(c, 2, env),
        cx.sym(c, 3, env),
    );
    let pat = a.trim_matches('"');
    let fast_byte = (op == "regex" && !b.contains('$'))
        .then_some(pat)
        .and_then(|p| match p {
            "\\\\" => Some(b'\\'),
            "\\t" => Some(b'\t'),
            "\\n" => Some(b'\n'),
            "\\r" => Some(b'\r'),
            _ => None,
        });
    let anchor = op == "regex" && matches!(pat, "^" | "$") && !b.contains('$');
    let use_re = !anchor && fast_byte.is_none() && matches!(op, "regex" | "match");
    let (mut out, mut parts) = (Vals::new(), String::new());
    for v in input {
        match op {
            "" => out.extend(cx.str_of(v)),
            "join" => {
                let s = cx.text(v);
                if !s.is_empty() {
                    if !parts.is_empty() {
                        parts += a;
                    }
                    parts += &s;
                }
            }
            "length" => out.push(Val::Int(cx.text(v).len() as i64)),
            "match" => {
                if with_regex(a, |r| r.is_match(&cx.text(v))) {
                    out.push(v);
                }
            }
            "split" => {
                let s = cx.text(v).into_owned();
                out.extend(s.split(a).filter_map(|p| cx.str_val(p)));
            }
            "regex" | "lower" | "strip" => {
                let repl = match (op, fast_byte, use_re) {
                    ("lower", ..) => Some(cx.text(v).to_lowercase()),
                    ("strip", ..) => cx.text(v).strip_prefix(a).map(str::to_owned),
                    ("regex", Some(n), _) => {
                        let s = cx.text(v);
                        s.as_bytes().contains(&n).then(|| s.replace(n as char, b))
                    }
                    ("regex", None, false) if b.is_empty() => None,
                    ("regex", None, false) => {
                        let s = cx.text(v);
                        Some(if pat == "^" {
                            format!("{b}{s}")
                        } else {
                            format!("{s}{b}")
                        })
                    }
                    ("regex", None, true) => {
                        let s = cx.text(v);
                        match with_regex(a, |r| r.replace_all(&s, b)) {
                            Cow::Borrowed(_) => None,
                            Cow::Owned(s) => Some(s),
                        }
                    }
                    _ => None,
                };
                out.extend(match repl {
                    Some(r) => cx.str_val(&r),
                    None => cx.str_of(v),
                });
            }
            _ => {}
        }
    }
    out.extend(cx.str_val(&parts));
    if matches!(op, "match" | "length") {
        out
    } else {
        dedup(out)
    }
}

fn attr(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let input = live(cx.arg(c, 0, env));
    let tag = c.named("tag").map(|e| lit(cx, Some(e)).unwrap_or(0));
    let name = if tag.is_none() { cx.sym(c, 1, env) } else { "" };
    let mut out = Vals::new();
    for l in input.iter().filter_map(|v| v.loc()) {
        let got = if let Some(k) = tag {
            cx.node_tag(l, k)
        } else if name == "text" {
            cx.str_of(Val::Node(l))
        } else {
            cx.read_key(DepKey::Tree(l.tree));
            let t = cx.tree(l.tree);
            let nd = &t.nodes[l.node as usize];
            let s = &nd.spec;
            match name {
                "kind" => Some(Val::Sym(s.kind)),
                "start_line" => Some(Val::Int(t.position(s.start, false)[0])),
                "end_line" => Some(Val::Int(t.position(s.end, true)[0])),
                "start_col" => Some(Val::Int(t.position(s.start, false)[1])),
                "end_col" => Some(Val::Int(t.position(s.end, true)[1])),
                "start_byte" => Some(Val::Int(s.start as i64)),
                "end_byte" => Some(Val::Int(s.end as i64)),
                "id" => Some(Val::Int(l.node as i64)),
                "ref" => cx.str_val(&format!("{}:{}", l.tree, l.node)),
                "tree" => Some(Val::sym(&t.name)),
                "span" => cx.str_val(&format!("{}:{}", s.start, s.end)),
                "sibling" => (nd.parent != NONE).then(|| {
                    let n = t
                        .kids(nd.parent)
                        .take_while(|&k| k != l.node)
                        .filter(|&k| t.nodes[k as usize].spec.flags & NAMED_FLAG != 0)
                        .count();
                    Val::Int(n as i64)
                }),
                _ => None,
            }
        };
        out.extend(got);
    }
    dedup(out)
}
