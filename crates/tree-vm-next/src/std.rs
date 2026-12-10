use std::hash::BuildHasher;
use std::sync::{Arc, OnceLock, RwLock};

use regex::Regex;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::rel::{DepKey, SUBTREE_SHARDS, SetIndex, SubtreeCache, TreeSlice};
use crate::term::{self, Call, Elem, Env, Expr};
use crate::tree::NAMED_FLAG;
use crate::val::{Loc, Val, Vals, dedup, intern, kind_bit, live, preorder, resolve};
use crate::vm::{Cx, Native, Outcome};

/// Core + Standard Library builtins for the VM (completely domain-agnostic).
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
        ("only", only),
        ("min_by", |cx, c, env| pick(cx, c, env, false)),
        ("max_by", |cx, c, env| pick(cx, c, env, true)),
        ("reach", reach),
        ("text", text),
        ("attr", attr),
        ("data", data),
    ]
}

fn edge(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let kind = cx.sym(c, 0, env);
    let Some(k) = cx.program.edges.iter().position(|e| *e == kind) else {
        return Val::Stop.one();
    };
    let from = live(&cx.arg(c, 1, env));
    let to = live(&cx.arg(c, 2, env));
    for t in &to {
        let Some(tl) = t.loc() else { continue };
        let mut rows = vec![Vec::new()];
        for name in &cx.program.attrs {
            let e = cx.named(c, name);
            let vals = live(&e.map_or_else(Vals::new, |e| cx.apply_expr(e, env, t.one())));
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
        for f in &from {
            if let Some(fl) = f.loc() {
                for r in &rows {
                    cx.link(k as u16, fl, tl, r[..].into());
                }
            }
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    for v in live(&cx.arg(c, 0, env)) {
        let s = cx.text(v).into_owned();
        cx.out.extend_from_slice(s.as_bytes());
    }
    Val::Stop.one()
}

fn parse(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let at = live(&cx.arg(c, 0, env));
    let grammar = cx.sym(c, 1, env);
    for v in at {
        if let Some(l) = v.loc() {
            let text = cx.text(v).into_owned();
            cx.mounts.push((l, text, grammar.to_owned()));
        }
    }
    Val::Stop.one()
}

fn if_(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    match live(&cx.arg(c, 0, env)).is_empty() {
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
                    |v| matches!(v, Val::Node(l) if term::matches(cx, &t, *l, &mut env.clone()) == keep),
                )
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

fn lit(cx: &mut Cx<'_>, e: Option<&Expr>) -> Option<u32> {
    match e {
        Some(Expr::Lit(v)) => v.first().map(|x| cx.symbol(*x)),
        _ => None,
    }
}

fn roots(cx: &Cx<'_>, set: &Vals) -> Vec<Loc> {
    let mut out = Vec::new();
    for v in set {
        match v {
            Val::Node(l) | Val::Type(l) => out.push(*l),
            Val::Sym(s) => {
                let sees = &cx.program.scopes[cx.scope].sees;
                for (i, f) in cx.items.iter().enumerate() {
                    if f.alive && f.set == *s && sees.contains(&f.scope) {
                        out.push(Loc::new(i as u32, f.tree.root));
                    }
                }
            }
            _ => {}
        }
    }
    out
}

/// Preorder traversal of subtree `at` with O(1) `subtree_mask` pruning.
fn within(
    cx: &mut Cx<'_>,
    at: Loc,
    stop: Option<&Elem>,
    env: &Env,
    scoped: bool,
    want_mask: u64,
) -> Vec<Loc> {
    if want_mask != 0 {
        let t = cx.tree(at.tree);
        if let Some(&m) = t.subtree_mask.get(at.node as usize)
            && (m & want_mask) == 0
        {
            return Vec::new();
        }
    }
    let mut e = env.clone();
    preorder(at, |p, s| {
        e.truncate(env.len());
        let shut = p != at
            && (scoped && cx.program.scope_kinds.contains(&cx.node_kind(p))
                || stop.is_some_and(|t| term::matches(cx, t, p, &mut e)));
        if !shut {
            let t = cx.tree(p.tree);
            for k in t.kids(p.node) {
                if want_mask != 0
                    && let Some(&m) = t.subtree_mask.get(k as usize)
                    && (m & want_mask) == 0
                {
                    continue;
                }
                s.push(Loc::new(p.tree, k));
            }
        }
    })
}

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
                && term::matches(cx, t, s, &mut env.clone())
            {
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
                    .filter(|e| {
                        without.is_none_or(|i| e.attrs.get(i).is_none_or(|v| *v == Val::Stop))
                    })
                    .map(|e| e.to)
                    .collect(),
                _ => Vec::new(),
            };
            next.extend(got.into_iter().filter(|l| seen.insert(*l)));
        }
        if next.is_empty() {
            break;
        }
        let vals: Vals = next.iter().map(|&l| Val::Node(l)).collect();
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
    let want = cx.named(c, "key").map(|k| {
        cx.eval(k, env)
            .iter()
            .map(|&x| cx.symbol(x))
            .collect::<Vec<_>>()
    });
    let root = cx.program.root;
    let mut out = Vals::new();
    for v in live(from) {
        if let Val::Sym(set_sym) = v
            && !cx.reference_mode
            && cx.track_deps
        {
            lookup_set(cx, c, env, set_sym, t, want.as_deref(), &mut out);
            continue;
        }
        if cx.reference_mode || !cx.track_deps {
            for r in roots(cx, &v.one()) {
                let (all, map) = build_index(cx, c, env, r, t, want.is_some());
                match &want {
                    None => out.extend(all.into_iter().map(Val::Node)),
                    Some(keys) => {
                        for k in keys {
                            if let Some(ls) = map.get(k) {
                                out.extend(ls.iter().map(|&l| Val::Node(l)));
                            }
                        }
                    }
                }
            }
            continue;
        }
        let Some(r) = v.loc() else {
            continue;
        };
        let mut sig: SmallVec<[Val; 4]> = SmallVec::new();
        sig.push(Val::Int(c as *const Call as i64));
        sig.push(Val::Node(r));
        sig.push(Val::Int(cx.scope as i64));
        for (name, vals) in env.iter().filter(|x| x.0 != root && c.free.contains(&x.0)) {
            sig.push(Val::Sym(*name));
            sig.extend(vals.iter().copied());
            sig.push(Val::Stop);
        }
        let sub_id = FxBuildHasher.hash_one(&sig);
        let shard = &cx.rel.subtree_indexes.0[(sub_id as usize) & (SUBTREE_SHARDS - 1)];
        let tree_ver = cx.rel.version(DepKey::Tree(r.tree));

        let hit = if !cx.tag_overlay_ver.is_empty()
            && let Some((orev, entry)) = cx.local_subtrees.get(&sub_id)
            && *orev == cx.local_overlay_rev
        {
            Some(entry.clone())
        } else {
            let guard = shard.read().expect("subtree_indexes");
            guard
                .get(&sub_id)
                .filter(|entry| {
                    entry.tree_ver == tree_ver
                        && entry
                            .dep_keys
                            .iter()
                            .all(|&(k, ver)| cx.dep_version(k) == ver)
                })
                .cloned()
        };

        let (entry, was_hit) = if let Some(entry) = hit {
            (entry, true)
        } else {
            cx.push_deps();
            let (all_locs, map) = build_index(cx, c, env, r, t, want.is_some());
            let mut deps = cx.deps_stack.pop().unwrap_or_default();
            cx.crag.flatten_deps(&mut deps);
            let overlay_touched = !cx.tag_overlay_ver.is_empty()
                && deps.keys.keys().any(|k| {
                    matches!(*k, DepKey::Tag(ti, tk) if ti == cx.cur_item && cx.tag_overlay_ver.contains_key(&tk))
                });
            deps.keys.remove(&DepKey::Tree(r.tree));
            let dep_keys: Box<[(DepKey, u32)]> = if deps.keys.is_empty() {
                Box::default()
            } else {
                deps.keys.drain().collect()
            };
            cx.recycle_deps(deps);
            let buckets: FxHashMap<u32, Box<[Loc]>> = map
                .into_iter()
                .map(|(k, ls)| (k, ls.into_boxed_slice()))
                .collect();
            let entry = Arc::new(SubtreeCache {
                tree_ver,
                all: all_locs.into_iter().map(Val::Node).collect(),
                buckets,
                dep_keys,
            });
            if overlay_touched {
                cx.local_subtrees
                    .insert(sub_id, (cx.local_overlay_rev, entry.clone()));
            } else {
                let mut guard = shard.write().expect("subtree_indexes");
                if guard.len() >= 4_000 {
                    guard.clear();
                }
                guard.insert(sub_id, entry.clone());
            }
            (entry, false)
        };

        cx.read_key(DepKey::Tree(r.tree));
        for &(k, _) in &entry.dep_keys {
            cx.read_key(k);
        }
        let outcome = if was_hit {
            cx.hits += 1;
            Outcome::Hit
        } else {
            cx.misses += 1;
            Outcome::Miss
        };
        cx.record_eval(intern("reach"), outcome, 0);
        match &want {
            None => out.extend(entry.all.iter().copied()),
            Some(keys) => {
                for k in keys {
                    if let Some(ls) = entry.buckets.get(k) {
                        out.extend(ls.iter().map(|&l| Val::Node(l)));
                    }
                }
            }
        }
    }
    dedup(out)
}

/// Keyed monoidal set-index lookup: O(|changed trees|) incremental maintenance + lock-free parallel reads.
fn lookup_set(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &Env,
    set_sym: u32,
    t: &Elem,
    want: Option<&[u32]>,
    out: &mut Vals,
) {
    let root = cx.program.root;
    let mut sig: SmallVec<[Val; 4]> = SmallVec::new();
    sig.push(Val::Int(c as *const Call as i64));
    sig.push(Val::Sym(set_sym));
    sig.push(Val::Int(cx.scope as i64));
    for (name, vals) in env.iter().filter(|x| x.0 != root && c.free.contains(&x.0)) {
        sig.push(Val::Sym(*name));
        sig.extend(vals.iter().copied());
        sig.push(Val::Stop);
    }
    let idx_id = FxBuildHasher.hash_one(&sig);
    let keyed = want.is_some();
    let rev = cx.rel.rev;
    let set_ver = cx.rel.version(DepKey::Set(set_sym));

    let fast_idx = {
        let map = cx.rel.set_indexes.read().expect("set_indexes");
        map.get(&idx_id)
            .filter(|idx| {
                !(idx.has_extra && idx.built_phase != cx.phase_idx)
                    && (idx.verified_at == rev || (idx.set_ver == set_ver && !idx.has_extra))
            })
            .cloned()
    };

    let mut rebuilt = 0usize;
    let idx = if let Some(idx) = fast_idx {
        idx
    } else {
        let lock = cx.rel.index_lock(idx_id);
        let _guard = lock.lock().expect("index_lock");

        let existing = cx
            .rel
            .set_indexes
            .read()
            .expect("set_indexes")
            .get(&idx_id)
            .cloned();
        let already_fresh = existing.as_ref().is_some_and(|idx| {
            !(idx.has_extra && idx.built_phase != cx.phase_idx)
                && (idx.verified_at == rev || (idx.set_ver == set_ver && !idx.has_extra))
        });

        if already_fresh {
            existing.expect("fresh")
        } else {
            let members: Vec<(u32, u32, u32)> = {
                let sees = &cx.program.scopes[cx.scope].sees;
                cx.items
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| f.alive && f.set == set_sym && sees.contains(&f.scope))
                    .map(|(i, f)| (i as u32, f.tree.root, f.version))
                    .collect()
            };

            let needs_sync = match &existing {
                None => true,
                Some(idx) => {
                    idx.set_ver != set_ver
                        || idx.per_tree.len() != members.len()
                        || (idx.has_extra
                            && members.iter().any(|&(ti, _, ver)| {
                                idx.per_tree.get(&ti).is_none_or(|s| {
                                    s.tree_ver != ver
                                        || s.extra_deps.iter().any(|&(k, v)| cx.dep_version(k) != v)
                                })
                            }))
                }
            };

            if needs_sync {
                let existed = existing.is_some();
                let mut idx = existing.map(|a| (*a).clone()).unwrap_or_else(|| SetIndex {
                    keyed,
                    ..Default::default()
                });
                let live_set: FxHashSet<u32> = members.iter().map(|&(ti, _, _)| ti).collect();
                let mut touched_keys = FxHashSet::default();

                let gone: Vec<u32> = idx
                    .per_tree
                    .keys()
                    .copied()
                    .filter(|ti| !live_set.contains(ti))
                    .collect();
                for ti in gone {
                    if let Some(old) = idx.per_tree.remove(&ti) {
                        rebuilt += 1;
                        for (k, _) in old.entries {
                            touched_keys.insert(k);
                            if let Some(b) = idx.buckets.get_mut(&k) {
                                b.retain(|l| l.tree != ti);
                                if b.is_empty() {
                                    idx.buckets.remove(&k);
                                }
                            }
                        }
                    }
                }

                let saved_deadline = cx.deadline.take();
                for &(ti, root_id, ver) in &members {
                    if cx.aborted() {
                        break;
                    }
                    let stale = idx.per_tree.get(&ti).is_none_or(|s| {
                        s.tree_ver != ver
                            || s.extra_deps.iter().any(|&(k, v)| cx.dep_version(k) != v)
                    });
                    if !stale {
                        continue;
                    }
                    rebuilt += 1;
                    let mut old_keys: FxHashMap<u32, Vec<Loc>> = FxHashMap::default();
                    if let Some(old) = idx.per_tree.remove(&ti) {
                        for (k, l) in old.entries {
                            old_keys.entry(k).or_default().push(l);
                        }
                    }
                    cx.push_deps();
                    let (all, map) = build_index(cx, c, env, Loc::new(ti, root_id), t, keyed);
                    let mut deps = cx.deps_stack.pop().unwrap_or_default();
                    cx.crag.flatten_deps(&mut deps);
                    deps.keys.retain(
                        |k, _| !matches!(*k, DepKey::Tree(t) | DepKey::Tag(t, _) if t == ti),
                    );
                    let extra_deps: Vec<_> = deps.keys.drain().collect();
                    cx.recycle_deps(deps);

                    let mut entries = Vec::new();
                    for (k, ls) in map {
                        if old_keys.remove(&k).is_none_or(|prev| prev != ls) {
                            touched_keys.insert(k);
                            let bucket = idx.buckets.entry(k).or_default();
                            bucket.retain(|l| l.tree != ti);
                            bucket.extend_from_slice(&ls);
                        }
                        for l in ls {
                            entries.push((k, l));
                        }
                    }
                    for (k, _) in old_keys {
                        touched_keys.insert(k);
                        if let Some(bucket) = idx.buckets.get_mut(&k) {
                            bucket.retain(|l| l.tree != ti);
                            if bucket.is_empty() {
                                idx.buckets.remove(&k);
                            }
                        }
                    }
                    idx.per_tree.insert(
                        ti,
                        TreeSlice {
                            tree_ver: ver,
                            all,
                            entries,
                            extra_deps,
                        },
                    );
                }
                cx.deadline = saved_deadline;

                if !keyed && rebuilt > 0 {
                    idx.all.clear();
                    for &(ti, _, _) in &members {
                        if let Some(s) = idx.per_tree.get(&ti) {
                            idx.all.extend_from_slice(&s.all);
                        }
                    }
                }
                idx.has_extra = idx.per_tree.values().any(|s| !s.extra_deps.is_empty());
                idx.built_phase = cx.phase_idx;
                idx.set_ver = set_ver;
                idx.verified_at = rev;
                let arc = Arc::new(idx);
                cx.rel
                    .set_indexes
                    .write()
                    .expect("set_indexes")
                    .insert(idx_id, arc.clone());
                if existed {
                    cx.rel.bump_indices(idx_id, &touched_keys);
                }
                arc
            } else {
                let mut idx = (*existing.expect("existing")).clone();
                idx.verified_at = rev;
                let arc = Arc::new(idx);
                cx.rel
                    .set_indexes
                    .write()
                    .expect("set_indexes")
                    .insert(idx_id, arc.clone());
                arc
            }
        }
    };

    match want {
        None => {
            cx.read_key(DepKey::Set(set_sym));
            out.extend(idx.all.iter().map(|&l| Val::Node(l)));
        }
        Some(keys) => {
            for &w in keys {
                cx.read_key(DepKey::Index(idx_id, w));
                if let Some(ls) = idx.buckets.get(&w) {
                    out.extend(ls.iter().map(|&l| Val::Node(l)));
                }
            }
        }
    }
    let outcome = if rebuilt > 0 {
        cx.misses += 1;
        Outcome::Miss
    } else {
        cx.hits += 1;
        Outcome::Hit
    };
    cx.record_eval(intern("reach"), outcome, 0);
}

fn build_index(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &Env,
    r: Loc,
    t: &Elem,
    keyed: bool,
) -> (Vec<Loc>, FxHashMap<u32, Vec<Loc>>) {
    let by = cx.named(c, "by");
    let (_, depth, stop) = options(c, usize::MAX);
    let root = cx.program.root;
    let (d, kinds) = term::root_path(t, root, &cx.program.scopes[cx.scope].data);
    let want_mask = kinds
        .as_ref()
        .map_or(0, |ks| ks.iter().fold(0u64, |acc, &k| acc | kind_bit(k)));
    let mut all = Vec::new();
    let mut by_key: FxHashMap<u32, Vec<Loc>> = FxHashMap::default();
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

fn compile_regex(pat: &str) -> Arc<Regex> {
    static CACHE: OnceLock<RwLock<FxHashMap<u32, Arc<Regex>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| RwLock::new(FxHashMap::default()));
    let key = intern(pat);
    if let Some(re) = cache.read().expect("regex cache").get(&key) {
        return re.clone();
    }
    let re = Arc::new(
        Regex::new(pat.trim_matches('"'))
            .unwrap_or_else(|_| Regex::new("$^").expect("never-match regex")),
    );
    cache.write().expect("regex cache").insert(key, re.clone());
    re
}

fn text(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = live(&cx.arg(c, 0, env));
    let (op, a, b) = (cx.sym(c, 1, env), cx.sym(c, 2, env), cx.sym(c, 3, env));
    let sym = |t: &str| (!t.is_empty()).then(|| Val::Sym(intern(t)));
    let keep_or_sym = |v: Val, s: &str| match v {
        Val::Sym(_) if !s.is_empty() => Some(v),
        _ => sym(s),
    };
    let re = if op == "regex" && matches!(a.trim_matches('"'), "^" | "$") && !b.contains('$') {
        None
    } else {
        matches!(op, "regex" | "match").then(|| compile_regex(a))
    };
    let (mut out, mut parts) = (Vals::new(), String::new());
    for v in input {
        let s = cx.text(v);
        match (op, &re) {
            ("", _) => out.extend(keep_or_sym(v, &s)),
            ("join", _) if !s.is_empty() => {
                if !parts.is_empty() {
                    parts += a;
                }
                parts += &s;
            }
            ("regex", None) => {
                if b.is_empty() {
                    out.extend(keep_or_sym(v, &s));
                } else if a.trim_matches('"') == "^" {
                    out.extend(sym(&format!("{b}{s}")));
                } else {
                    out.extend(sym(&format!("{s}{b}")));
                }
            }
            ("regex", Some(re)) => match re.replace_all(&s, b) {
                std::borrow::Cow::Borrowed(_) => out.extend(keep_or_sym(v, &s)),
                std::borrow::Cow::Owned(r) => out.extend(sym(&r)),
            },
            ("match", Some(re)) if re.is_match(&s) => out.push(v),
            ("lower", _) => out.extend(sym(&s.to_lowercase())),
            ("length", _) => out.push(Val::Int(s.len() as i64)),
            ("strip", _) => match s.strip_prefix(a) {
                Some(r) => out.extend(sym(r)),
                None => out.extend(keep_or_sym(v, &s)),
            },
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
        let got = match (tag, name) {
            (Some(k), _) => cx.node_tag(l, k),
            _ => {
                cx.read_key(DepKey::Tree(l.tree));
                let t = cx.tree(l.tree);
                let nd = &t.nodes[l.node as usize];
                let s = &nd.spec;
                match name {
                    "kind" => Some(Val::Sym(s.kind)),
                    "text" => {
                        let txt = t.text(l.node);
                        (!txt.is_empty()).then(|| Val::sym(txt))
                    }
                    "start_line" => Some(Val::Int(t.position(s.start, false)[0])),
                    "end_line" => Some(Val::Int(t.position(s.end, true)[0])),
                    "start_col" => Some(Val::Int(t.position(s.start, false)[1])),
                    "end_col" => Some(Val::Int(t.position(s.end, true)[1])),
                    "start_byte" => Some(Val::Int(s.start as i64)),
                    "end_byte" => Some(Val::Int(s.end as i64)),
                    "id" => Some(Val::Int(l.node as i64)),
                    "ref" => Some(Val::sym(&format!("{}:{}", l.tree, l.node))),
                    "tree" => Some(Val::sym(&t.name)),
                    "span" => Some(Val::sym(&format!("{}:{}", s.start, s.end))),
                    "sibling" => (nd.parent != crate::tree::NONE).then(|| {
                        let i = t
                            .kids(nd.parent)
                            .take_while(|&k| k != l.node)
                            .filter(|&k| t.nodes[k as usize].spec.flags & NAMED_FLAG != 0)
                            .count();
                        Val::Int(i as i64)
                    }),
                    _ => None,
                }
            }
        };
        out.extend(got);
    }
    dedup(out)
}

fn data(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let name = intern(cx.sym(c, 0, env));
    cx.program.scopes[cx.scope]
        .data
        .get(&name)
        .cloned()
        .unwrap_or_default()
}
