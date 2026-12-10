use std::borrow::Cow;
use std::hash::BuildHasher;
use std::sync::{Arc, OnceLock, RwLock};

use rayon::prelude::*;
use regex::Regex;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::load::Plan;
use crate::store::{DepKey, SetIndex, SetQuery, SubtreeCache, TreeSlice};
use crate::term::{self, Call, Elem, Env, Expr};
use crate::tree::NAMED_FLAG;
use crate::val::{Loc, Val, Vals, dedup, intern, kind_bit, live, preorder, resolve};
use crate::vm::{Cx, Native, State};

pub fn builtins() -> Vec<(&'static str, Native)> {
    vec![
        ("edge", edge),
        ("emit", emit),
        ("parse", parse),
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
        ("only", |cx, c, env| {
            let v = dedup(live(&cx.arg(c, 0, env)));
            if v.len() == 1 { v } else { Vals::new() }
        }),
        ("min_by", |cx, c, env| pick(cx, c, env, false)),
        ("max_by", |cx, c, env| pick(cx, c, env, true)),
        ("reach", reach),
        ("text", text),
        ("attr", attr),
        ("data", |cx, c, env| {
            let k = intern(cx.sym(c, 0, env));
            cx.program.scopes[cx.scope]
                .data
                .get(&k)
                .cloned()
                .unwrap_or_default()
        }),
    ]
}

fn edge(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let kind = cx.sym(c, 0, env);
    let Some(k) = cx.program.edges.iter().position(|e| e == kind) else {
        return Val::Stop.one();
    };
    let (from, to) = (live(&cx.arg(c, 1, env)), live(&cx.arg(c, 2, env)));
    for t in &to {
        let Some(tl) = t.loc() else { continue };
        let mut rows = vec![Vec::new()];
        for name in &cx.program.attrs {
            let vals = live(
                &cx.named(c, name)
                    .map_or_else(Vals::new, |e| cx.apply_expr(e, env, t.one())),
            );
            let vals = if vals.is_empty() {
                Val::Stop.one()
            } else {
                vals
            };
            rows = rows
                .iter()
                .flat_map(|r| vals.iter().map(|v| [&r[..], &[*v]].concat()))
                .collect();
        }
        for fl in from.iter().filter_map(|f| f.loc()) {
            for r in &rows {
                cx.link(k as u16, fl, tl, r);
            }
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let (was_emit, buf_mark, span_mark) = (
        std::mem::replace(&mut cx.s.in_emit, true),
        cx.s.tmp_buf.len(),
        cx.s.tmp_spans.len(),
    );
    let vals = live(&cx.arg(c, 0, env));
    for v in vals {
        let s = cx.text(v).into_owned();
        cx.s.out.extend_from_slice(s.as_bytes());
    }
    cx.s.tmp_buf.truncate(buf_mark);
    cx.s.tmp_spans.truncate(span_mark);
    cx.s.in_emit = was_emit;
    Val::Stop.one()
}

fn parse(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let (at, grammar) = (live(&cx.arg(c, 0, env)), cx.sym(c, 1, env));
    for v in at {
        if let Some(l) = v.loc() {
            let text = cx.text(v).into_owned();
            cx.s.mounts.push((l, text, grammar.to_owned()));
        }
    }
    Val::Stop.one()
}

fn if_(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let i = if live(&cx.arg(c, 0, env)).is_empty() {
        2
    } else {
        1
    };
    cx.arg(c, i, env)
}

fn settle(out: Vals) -> Vals {
    let stop = out.contains(&Val::Stop);
    let mut out = dedup(live(&out));
    if out.is_empty() && stop {
        out.push(Val::Stop);
    }
    out
}

fn union(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let mut out = Vals::new();
    for i in 0..c.args.len() {
        out.extend(cx.arg(c, i, env));
    }
    settle(out)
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
                .filter(|v| {
                    matches!(v, Val::Node(l) if term::matches(cx, &t, *l, &mut env.clone()) == keep)
                })
                .collect(),
            None => {
                let b = cx.arg(c, i, env);
                if b.len() > 16 {
                    let bset: FxHashSet<Val> = b.iter().copied().collect();
                    a.into_iter().filter(|v| bset.contains(v) == keep).collect()
                } else {
                    a.into_iter().filter(|v| b.contains(v) == keep).collect()
                }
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
                let args = std::iter::once(Expr::Lit(g))
                    .chain(args.iter().cloned())
                    .collect();
                out.extend(
                    cx.eval(
                        &Expr::Call(
                            Call {
                                f: *f,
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

fn pick(cx: &mut Cx<'_>, c: &Call, env: &Env, max: bool) -> Vals {
    let mut best: Option<(Option<Val>, Val)> = None;
    for v in live(&cx.arg(c, 0, env)) {
        let k = cx.apply(c, 1, env, v.one()).first().copied();
        let better = best.is_none_or(|(b, _)| {
            let o = match (k, b) {
                (Some(Val::Int(x)), Some(Val::Int(y))) => x.cmp(&y),
                (Some(x), Some(y)) => cx.text(x).into_owned().cmp(&cx.text(y).into_owned()),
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

fn lit(cx: &mut Cx<'_>, e: Option<&Expr>) -> Option<u32> {
    match e {
        Some(Expr::Lit(v)) => v.first().map(|x| cx.symbol(*x)),
        _ => None,
    }
}

fn roots(cx: &Cx<'_>, set: &Vals) -> Vec<Loc> {
    let sees = &cx.program.scopes[cx.scope].sees;
    let mut out = Vec::new();
    for v in set {
        match v {
            Val::Node(l) | Val::Type(l) => out.push(*l),
            Val::Sym(s) => out.extend(
                cx.state
                    .items
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| f.alive && f.set == *s && sees.contains(&f.scope))
                    .map(|(i, f)| Loc::new(i as u32, f.tree.root)),
            ),
            _ => {}
        }
    }
    out
}

fn within(
    cx: &mut Cx<'_>,
    at: Loc,
    stop: Option<&Elem>,
    env: &Env,
    scoped: bool,
    want_mask: u64,
) -> Vec<Loc> {
    if want_mask != 0
        && cx
            .tree(at.tree)
            .subtree_mask
            .get(at.node as usize)
            .is_some_and(|&m| m & want_mask == 0)
    {
        return Vec::new();
    }
    let mut e = env.clone();
    preorder(at, |p, s| {
        e.truncate(env.len());
        let shut = p != at
            && (scoped && cx.program.scope_kinds.contains(&cx.node_kind(p))
                || stop.is_some_and(|t| term::matches(cx, t, p, &mut e)));
        if !shut {
            let t = cx.tree(p.tree);
            s.extend(
                t.kids(p.node)
                    .filter(|&k| {
                        want_mask == 0
                            || t.subtree_mask
                                .get(k as usize)
                                .is_none_or(|&m| m & want_mask != 0)
                    })
                    .map(|k| Loc::new(p.tree, k)),
            );
        }
    })
}

fn options(c: &Call, mut depth: usize) -> (Option<&Expr>, usize, Option<&Elem>) {
    let (mut lambda, mut stop) = (None, None);
    for a in c.args.iter().skip(2) {
        match a {
            Expr::Lambda(..) => lambda = Some(a),
            Expr::Lit(v) if let Some(Val::Int(n)) = v.first() => depth = *n as usize,
            Expr::Term(t) => stop = Some(&**t),
            _ => {}
        }
    }
    (lambda, depth, stop)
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
    let (mut level, mut seen, mut out) = (roots(cx, &from), FxHashSet::default(), Vals::new());
    for i in 0..depth {
        let mut next = Vec::new();
        for s in level {
            if i > 0 && stop.is_some_and(|t| term::matches(cx, t, s, &mut env.clone())) {
                continue;
            }
            let got: Vec<Loc> = match (field, step, kind) {
                (Some(f), ..) => {
                    cx.read_key(DepKey::Tree(s.tree));
                    let t = cx.tree(s.tree);
                    t.kids(s.node)
                        .filter(|&k| t.nodes[k as usize].spec.field == f)
                        .map(|k| Loc::new(s.tree, k))
                        .collect()
                }
                (_, "parent", _) => cx.up(s, 1).into_iter().collect(),
                (_, "scope", _) => cx.up(s, 1).into_iter().map(|p| cx.owner(p)).collect(),
                (_, "child", _) => {
                    cx.read_key(DepKey::Tree(s.tree));
                    cx.tree(s.tree)
                        .kids(s.node)
                        .map(|k| Loc::new(s.tree, k))
                        .collect()
                }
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
        match lambda {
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

fn call_sig(cx: &Cx<'_>, c: &Call, env: &Env, head: Val) -> u64 {
    let mut sig: SmallVec<[Val; 4]> = SmallVec::from_slice(&[
        Val::Int(c as *const Call as i64),
        head,
        Val::Int(cx.scope as i64),
    ]);
    for (name, vals) in env
        .iter()
        .filter(|x| x.0 != cx.program.root && c.free.contains(&x.0))
    {
        sig.push(Val::Sym(*name));
        sig.extend(vals.iter().copied());
        sig.push(Val::Stop);
    }
    FxBuildHasher.hash_one(&sig)
}

fn emit_bucket<S: AsRef<[Loc]>>(
    out: &mut Vals,
    want: Option<&[u32]>,
    all: &[Loc],
    map: &FxHashMap<u32, S>,
) {
    match want {
        None => out.extend(all.iter().map(|&l| Val::Node(l))),
        Some(ks) => out.extend(
            ks.iter()
                .flat_map(|k| map.get(k))
                .flat_map(|s| s.as_ref().iter().copied())
                .map(Val::Node),
        ),
    }
}

fn lookup(cx: &mut Cx<'_>, c: &Call, env: &Env, from: &Vals, t: &Elem) -> Vals {
    let want = cx.named(c, "key").map(|k| {
        cx.eval(k, env)
            .iter()
            .map(|&x| cx.symbol(x))
            .collect::<Vec<_>>()
    });
    let mut out = Vals::new();
    for v in live(from) {
        if let Val::Sym(set_sym) = v
            && !cx.state.cfg.reference
            && cx.track_deps
        {
            lookup_set(cx, c, env, set_sym, t, want.as_deref(), &mut out);
            continue;
        }
        let Some(r) = v.loc() else {
            for r in roots(cx, &v.one()) {
                let (all, map) = build_index(cx, c, env, r, t, want.is_some());
                emit_bucket(&mut out, want.as_deref(), &all, &map);
            }
            continue;
        };
        if cx.state.cfg.reference || !cx.track_deps {
            let (all, map) = build_index(cx, c, env, r, t, want.is_some());
            emit_bucket(&mut out, want.as_deref(), &all, &map);
            continue;
        }
        let (sub_id, tree_ver) = (
            call_sig(cx, c, env, Val::Node(r)),
            cx.dep_version(DepKey::Tree(r.tree)),
        );
        let valid = |e: &Arc<SubtreeCache>| {
            e.tree_ver == tree_ver && e.dep_keys.iter().all(|&(k, ver)| cx.dep_version(k) == ver)
        };
        let hit =
            cx.s.local_subtrees
                .get(&sub_id)
                .cloned()
                .filter(&valid)
                .or_else(|| cx.state.rel.subtrees.get(&sub_id).filter(&valid));
        let (entry, was_hit) = match hit {
            Some(e) => (e, true),
            None => {
                cx.deps_stack.push(Default::default());
                let (all, map) = build_index(cx, c, env, r, t, want.is_some());
                let mut deps = cx.deps_stack.pop().unwrap_or_default();
                cx.state.crag.flatten_deps(&mut deps);
                let tainted = deps
                    .keys
                    .keys()
                    .any(|&k| cx.dep_version(k) != cx.state.rel.version(k));
                deps.keys.remove(&DepKey::Tree(r.tree));
                let entry = Arc::new(SubtreeCache {
                    tree_ver,
                    all: all.into_boxed_slice(),
                    buckets: map
                        .into_iter()
                        .map(|(k, ls)| (k, ls.into_boxed_slice()))
                        .collect(),
                    dep_keys: deps.keys.drain().collect(),
                });
                if tainted {
                    cx.s.local_subtrees.insert(sub_id, entry.clone());
                } else {
                    cx.state.rel.subtrees.insert(sub_id, entry.clone());
                }
                (entry, false)
            }
        };
        cx.read_key(DepKey::Tree(r.tree));
        for &(k, _) in &entry.dep_keys {
            cx.read_key(k);
        }
        cx.record_reach(was_hit);
        emit_bucket(&mut out, want.as_deref(), &entry.all, &entry.buckets);
    }
    dedup(out)
}

fn purge_tree(
    buckets: &mut FxHashMap<u32, Vec<Loc>>,
    keys: &[u32],
    ti: u32,
    touched: &mut FxHashSet<u32>,
) {
    for &k in keys {
        touched.insert(k);
        if let Some(b) = buckets.get_mut(&k) {
            b.retain(|l| l.tree != ti);
            if b.is_empty() {
                buckets.remove(&k);
            }
        }
    }
}

pub fn sync_stale_indexes(plan: &Plan, pi: usize, state: &mut State) {
    let slots: Vec<(u64, Arc<RwLock<SetIndex>>, usize)> = state
        .rel
        .set_indexes
        .read()
        .expect("set_indexes")
        .iter()
        .filter_map(|(&id, slot)| {
            let idx = slot.read().expect("set_index");
            let stale = (idx.verified_at != state.rel.rev || idx.built_phase != pi as u16)
                && (idx.set_ver != state.rel.version(DepKey::Set(idx.query.set_sym))
                    || idx.has_extra);
            stale.then(|| (id, slot.clone(), idx.query.scope))
        })
        .collect();
    for (idx_id, slot, scope) in slots {
        let touched = {
            let mut cx = Cx::new(&plan.program, state, u32::MAX, pi as u16, scope, true);
            sync_set_index(&mut cx, &slot).1
        };
        for k in touched {
            state.rel.bump(DepKey::Index(idx_id, k));
        }
    }
}

fn sync_set_index(cx: &mut Cx<'_>, slot: &RwLock<SetIndex>) -> (usize, FxHashSet<u32>) {
    let rev = cx.state.rel.rev;
    let fresh = |i: &SetIndex| {
        i.built
            && !(i.has_extra && i.built_phase != cx.phase_idx)
            && (i.verified_at == rev
                || (i.set_ver == cx.state.rel.version(DepKey::Set(i.query.set_sym))
                    && !i.has_extra))
    };
    if fresh(&slot.read().expect("set_index")) {
        return (0, FxHashSet::default());
    }
    let mut idx = slot.write().expect("set_index");
    if fresh(&idx) {
        return (0, FxHashSet::default());
    }
    let set_sym = idx.query.set_sym;
    let set_ver = cx.state.rel.version(DepKey::Set(set_sym));
    let sees = &cx.program.scopes[cx.scope].sees;
    let members: Vec<_> = cx
        .state
        .items
        .iter()
        .enumerate()
        .filter(|(_, f)| f.alive && f.set == set_sym && sees.contains(&f.scope))
        .map(|(i, f)| (i as u32, f.tree.root, f.version))
        .collect();
    let stale = |i: &SetIndex, ti: u32, ver: u32| {
        i.per_tree.get(&ti).is_none_or(|s| {
            s.tree_ver != ver || s.extra_deps.iter().any(|&(k, v)| cx.dep_version(k) != v)
        })
    };
    let (existed, mut rebuilt, mut touched) = (idx.built, 0usize, FxHashSet::default());
    if !existed
        || idx.set_ver != set_ver
        || idx.per_tree.len() != members.len()
        || (idx.has_extra && members.iter().any(|&(ti, _, ver)| stale(&idx, ti, ver)))
    {
        let live: FxHashSet<u32> = members.iter().map(|&(ti, _, _)| ti).collect();
        let dead: Vec<u32> = idx
            .per_tree
            .keys()
            .copied()
            .filter(|ti| !live.contains(ti))
            .collect();
        for ti in dead {
            if let Some(old) = idx.per_tree.remove(&ti) {
                rebuilt += 1;
                purge_tree(&mut idx.buckets, &old.keys, ti, &mut touched);
            }
        }
        let stale_members: Vec<(u32, u32, u32)> = members
            .iter()
            .copied()
            .filter(|&(ti, _, ver)| stale(&idx, ti, ver))
            .collect();
        let (q, keyed) = (&idx.query, idx.keyed);
        let build_one = |&(ti, root_id, ver): &(u32, u32, u32)| {
            let mut sub = Cx::new(cx.program, cx.state, u32::MAX, cx.phase_idx, cx.scope, true);
            let (all, map) = build_index(
                &mut sub,
                &q.call,
                &q.env,
                Loc::new(ti, root_id),
                &q.elem,
                keyed,
            );
            let mut deps = sub.deps_stack.pop().unwrap_or_default();
            sub.state.crag.flatten_deps(&mut deps);
            deps.keys
                .retain(|k, _| !matches!(*k, DepKey::Tree(t) | DepKey::Tag(t, _) if t == ti));
            (ti, ver, all, map, deps.keys.drain().collect::<Vec<_>>())
        };
        let built: Vec<_> = if stale_members.len() >= 64
            && !cx.state.cfg.reference
            && rayon::current_thread_index().is_none()
        {
            stale_members
                .par_iter()
                .filter(|_| !cx.aborted())
                .map(build_one)
                .collect()
        } else {
            stale_members
                .iter()
                .take_while(|_| !cx.aborted() && !cx.s.cut)
                .map(build_one)
                .collect()
        };
        for (ti, ver, all, map, extra_deps) in built {
            rebuilt += 1;
            if let Some(old) = idx.per_tree.remove(&ti) {
                purge_tree(&mut idx.buckets, &old.keys, ti, &mut touched);
            }
            let mut keys = Vec::with_capacity(map.len());
            for (k, ls) in map {
                touched.insert(k);
                keys.push(k);
                idx.buckets.entry(k).or_default().extend(ls);
            }
            idx.per_tree.insert(
                ti,
                TreeSlice {
                    tree_ver: ver,
                    all,
                    keys,
                    extra_deps,
                },
            );
        }
        if !keyed && rebuilt > 0 {
            idx.all = members
                .iter()
                .filter_map(|&(ti, _, _)| idx.per_tree.get(&ti))
                .flat_map(|s| s.all.iter().copied())
                .collect();
        }
        (idx.has_extra, idx.built_phase, idx.set_ver) = (
            idx.per_tree.values().any(|s| !s.extra_deps.is_empty()),
            cx.phase_idx,
            set_ver,
        );
    }
    (idx.verified_at, idx.built) = (rev, true);
    (
        rebuilt,
        if existed {
            touched
        } else {
            FxHashSet::default()
        },
    )
}

fn lookup_set(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &Env,
    set_sym: u32,
    t: &Elem,
    want: Option<&[u32]>,
    out: &mut Vals,
) {
    let idx_id = call_sig(cx, c, env, Val::Sym(set_sym));
    let slot = cx.state.rel.set_index(idx_id, || {
        SetIndex::new(
            SetQuery {
                set_sym,
                scope: cx.scope,
                call: c.clone(),
                elem: t.clone(),
                env: env.clone(),
            },
            want.is_some(),
        )
    });
    let (rebuilt, _) = sync_set_index(cx, &slot);
    match want {
        None => cx.read_key(DepKey::Set(set_sym)),
        Some(keys) => keys
            .iter()
            .for_each(|&w| cx.read_key(DepKey::Index(idx_id, w))),
    }
    let idx = slot.read().expect("set_index");
    emit_bucket(out, want, &idx.all, &idx.buckets);
    cx.record_reach(rebuilt == 0);
}

fn build_index(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &Env,
    r: Loc,
    t: &Elem,
    keyed: bool,
) -> (Vec<Loc>, FxHashMap<u32, Vec<Loc>>) {
    let (by, (_, depth, stop), root) = (cx.named(c, "by"), options(c, usize::MAX), cx.program.root);
    let (d, kinds) = term::root_path(t, root, &cx.program.scopes[cx.scope].data);
    let want_mask = kinds
        .as_ref()
        .map_or(0, |ks| ks.iter().fold(0u64, |a, &k| a | kind_bit(k)));
    let (mut all, mut by_key) = (Vec::new(), FxHashMap::<u32, Vec<Loc>>::default());
    for l in within(cx, r, stop, env, depth == 1, want_mask) {
        let mut e: Env = env
            .iter()
            .filter(|x| x.0 != root && c.free.contains(&x.0))
            .cloned()
            .collect();
        if d > 0 {
            e.push((root, Val::Node(l).one()));
        }
        if kinds
            .as_ref()
            .is_some_and(|k| !k.contains(&cx.node_kind(l)))
            || !cx.up(l, d).is_some_and(|a| term::matches(cx, t, a, &mut e))
        {
            continue;
        }
        all.push(l);
        if keyed {
            if !e.iter().any(|x| x.0 == root) {
                e.push((root, Val::Node(l).one()));
            }
            let got = match by {
                Some(b) => cx.eval(b, &e),
                None => e
                    .iter()
                    .rev()
                    .find(|x| x.0 != root && x.1.len() == 1)
                    .map_or(Val::Node(l).one(), |x| x.1.clone()),
            };
            for g in got {
                let list = by_key.entry(cx.symbol(g)).or_default();
                if list.last() != Some(&l) {
                    list.push(l);
                }
            }
        }
    }
    (all, by_key)
}

fn compile_regex(pat: &str) -> Arc<Regex> {
    static CACHE: OnceLock<RwLock<FxHashMap<u32, Arc<Regex>>>> = OnceLock::new();
    let (cache, key) = (CACHE.get_or_init(Default::default), intern(pat));
    if let Some(re) = cache.read().expect("regex").get(&key) {
        return re.clone();
    }
    let re = Arc::new(
        Regex::new(pat.trim_matches('"')).unwrap_or_else(|_| Regex::new("$^").expect("re")),
    );
    cache.write().expect("regex").insert(key, re.clone());
    re
}

fn text(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let (input, op, a, b) = (
        live(&cx.arg(c, 0, env)),
        cx.sym(c, 1, env),
        cx.sym(c, 2, env),
        cx.sym(c, 3, env),
    );
    let pat = a.trim_matches('"');
    let literal = (op == "regex" && !b.contains('$'))
        .then_some(pat)
        .and_then(|p| match p {
            "\\\\" => Some(b'\\'),
            "\\t" => Some(b'\t'),
            "\\n" => Some(b'\n'),
            "\\r" => Some(b'\r'),
            _ => None,
        });
    let anchor = op == "regex" && matches!(pat, "^" | "$") && !b.contains('$');
    let re =
        (!anchor && literal.is_none() && matches!(op, "regex" | "match")).then(|| compile_regex(a));
    let keep = |cx: &mut Cx<'_>, v: Val, s: &str| match v {
        Val::Sym(_) | Val::Tmp(_) if !s.is_empty() => Some(v),
        _ => cx.str_val(s),
    };
    let (mut out, mut parts) = (Vals::new(), String::new());
    for v in input {
        if op == "join" {
            let s = cx.text(v);
            if !s.is_empty() {
                if !parts.is_empty() {
                    parts += a;
                }
                parts += &s;
            }
            continue;
        }
        if let Some(needle) = literal {
            let hit = {
                let s = cx.text(v);
                s.as_bytes()
                    .contains(&needle)
                    .then(|| s.replace(needle as char, b))
            };
            match hit {
                Some(r) => out.extend(cx.str_val(&r)),
                None => {
                    let s = cx.text(v);
                    if !s.is_empty() {
                        if matches!(v, Val::Sym(_) | Val::Tmp(_)) {
                            out.push(v);
                        } else {
                            let owned = s.into_owned();
                            out.extend(cx.str_val(&owned));
                        }
                    }
                }
            }
            continue;
        }
        let s = cx.text(v).into_owned();
        match (op, &re) {
            ("", _) => out.extend(keep(cx, v, &s)),
            ("regex", None) if b.is_empty() => out.extend(keep(cx, v, &s)),
            ("regex", None) if pat == "^" => out.extend(cx.str_val(&format!("{b}{s}"))),
            ("regex", None) => out.extend(cx.str_val(&format!("{s}{b}"))),
            ("regex", Some(re)) => match re.replace_all(&s, b) {
                Cow::Borrowed(_) => out.extend(keep(cx, v, &s)),
                Cow::Owned(r) => out.extend(cx.str_val(&r)),
            },
            ("match", Some(re)) if re.is_match(&s) => out.push(v),
            ("lower", _) => out.extend(cx.str_val(&s.to_lowercase())),
            ("length", _) => out.push(Val::Int(s.len() as i64)),
            ("strip", _) => out.extend(match s.strip_prefix(a) {
                Some(r) => cx.str_val(r),
                None => keep(cx, v, &s),
            }),
            ("split", _) => out.extend(s.split(a).filter_map(|p| cx.str_val(p))),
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

fn attr(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = live(&cx.arg(c, 0, env));
    let tag = cx.named(c, "tag").map(|e| lit(cx, Some(e)).unwrap_or(0));
    let name = if tag.is_none() { cx.sym(c, 1, env) } else { "" };
    let mut out = Vals::new();
    for l in input.iter().filter_map(|v| v.loc()) {
        let got = if let Some(k) = tag {
            cx.node_tag(l, k)
        } else {
            cx.read_key(DepKey::Tree(l.tree));
            let t = cx.tree(l.tree);
            let nd = &t.nodes[l.node as usize];
            let s = &nd.spec;
            match name {
                "kind" => Some(Val::Sym(s.kind)),
                "text" => {
                    let txt = t.text(l.node).to_owned();
                    cx.str_val(&txt)
                }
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
                "sibling" => (nd.parent != crate::tree::NONE).then(|| {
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
