use std::hash::BuildHasher;
use std::sync::{Arc, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::eval::{Cx, Program};
use crate::ir::{Call, Elem, Env, Expr, Outcome, root_path};
use crate::store::{Bucket, DepKey, SetIndex, SetQuery, State, SubtreeSlice};
use crate::val::{Loc, Val, Vals, dedup, kind_bit, live};

pub fn options(c: &Call, mut depth: usize) -> (Option<&Expr>, usize, Option<&Elem>) {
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

fn scan_root(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &mut Env,
    r: Loc,
    t: &Elem,
    keyed: bool,
) -> (Vec<Loc>, FxHashMap<u32, Vec<Loc>>) {
    let (by, (_, depth, stop), root) = (cx.named(c, "by"), options(c, usize::MAX), cx.program.root);
    let (d, kinds) = root_path(t, root, &cx.program.scopes[cx.scope].data);
    let want_mask = kinds
        .as_ref()
        .map_or(0, |ks| ks.iter().fold(0u64, |a, &k| a | kind_bit(k)));
    if want_mask != 0
        && cx
            .tree(r.tree)
            .subtree_mask
            .get(r.node as usize)
            .is_some_and(|&m| m & want_mask == 0)
    {
        return (Vec::new(), FxHashMap::default());
    }
    let (mut all, mut by_key) = (Vec::new(), FxHashMap::<u32, Vec<Loc>>::default());
    let mut e: Env = env
        .iter()
        .filter(|x| x.0 != root && c.free.contains(&x.0))
        .cloned()
        .collect();
    let (base_len, env_mark, scoped) = (e.len(), env.len(), depth == 1);
    let mut stack = vec![r];
    while let Some(l) = stack.pop() {
        env.truncate(env_mark);
        let shut = l != r
            && (scoped && cx.program.scope_kinds.contains(&cx.node_kind(l))
                || stop.is_some_and(|s| cx.matches(s, l, env)));
        if !shut {
            let at = stack.len();
            let tr = cx.tree(l.tree);
            stack.extend(
                tr.kids(l.node)
                    .filter(|&k| {
                        want_mask == 0
                            || tr
                                .subtree_mask
                                .get(k as usize)
                                .is_none_or(|&m| m & want_mask != 0)
                    })
                    .map(|k| Loc::new(l.tree, k)),
            );
            stack[at..].reverse();
        }
        e.truncate(base_len);
        if d > 0 {
            e.push((root, Val::Node(l).one()));
        }
        if kinds
            .as_ref()
            .is_some_and(|k| !k.contains(&cx.node_kind(l)))
            || !cx.up(l, d).is_some_and(|a| cx.matches(t, a, &mut e))
        {
            continue;
        }
        if !keyed {
            all.push(l);
            continue;
        }
        if !e.iter().any(|x| x.0 == root) {
            e.push((root, Val::Node(l).one()));
        }
        let got = match by {
            Some(b) => cx.eval(b, &mut e),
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
    env.truncate(env_mark);
    (all, by_key)
}

type TrackedScan = (
    Vec<Loc>,
    FxHashMap<u32, Vec<Loc>>,
    Box<[(DepKey, u32)]>,
    bool,
);

fn scan_tracked(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &mut Env,
    r: Loc,
    t: &Elem,
    keyed: bool,
    strip_tags: bool,
) -> TrackedScan {
    let frame = cx.push_dep_frame();
    let (all, map) = scan_root(cx, c, env, r, t, keyed);
    let mut deps = cx.take_deps(frame);
    let tainted = deps
        .keys()
        .any(|&k| cx.dep_version(k) != cx.state.rel.version(k));
    deps.retain(|k, _| match *k {
        DepKey::Tree(ti) => ti != r.tree,
        DepKey::Tag(ti, _) if strip_tags => ti != r.tree,
        _ => true,
    });
    (all, map, deps.drain().collect(), tainted)
}

#[inline]
fn record_reach(cx: &mut Cx<'_>, hit: bool) {
    cx.record(
        cx.program.functions.len() as u32,
        if hit { Outcome::Hit } else { Outcome::Miss },
        0,
    );
}

pub fn lookup(cx: &mut Cx<'_>, c: &Call, env: &mut Env, from: &Vals, t: &Arc<Elem>) -> Vals {
    let want = cx.named(c, "key").map(|k| {
        cx.eval(k, env)
            .iter()
            .map(|&x| cx.symbol(x))
            .collect::<Vec<_>>()
    });
    let (mut out, cached) = (Vals::new(), cx.track_deps && !cx.state.cfg.reference);
    for v in live(from) {
        if cached && let Val::Sym(set_sym) = v {
            let idx_id = call_sig(cx, c, env, v);
            let slot = cx.state.rel.indexes.set(idx_id, || {
                SetIndex::new(
                    SetQuery {
                        set_sym,
                        scope: cx.scope,
                        call: c.clone(),
                        elem: Arc::clone(t),
                        env: env.clone(),
                    },
                    want.is_some(),
                )
            });
            let (rebuilt, _) = sync_set_index(cx, &slot);
            match want.as_deref() {
                None => cx.read_key(DepKey::Set(set_sym)),
                Some(ks) => ks
                    .iter()
                    .for_each(|&w| cx.read_key(DepKey::index(idx_id, w))),
            }
            let idx = slot.read().expect("set_index");
            emit_bucket(&mut out, want.as_deref(), &idx.all, &idx.buckets);
            record_reach(cx, rebuilt == 0);
            continue;
        }
        let Some(r) = v.loc().filter(|_| cached) else {
            for r in cx.roots(&[v]) {
                let (all, map) = scan_root(cx, c, env, r, t, want.is_some());
                emit_bucket(&mut out, want.as_deref(), &all, &map);
            }
            continue;
        };
        let (sub_id, tree_ver) = (
            call_sig(cx, c, env, Val::Node(r)),
            cx.dep_version(DepKey::Tree(r.tree)),
        );
        let valid = |e: &Arc<SubtreeSlice>| e.valid(tree_ver, |k| cx.dep_version(k));
        let hit =
            cx.s.local_subtrees
                .get(&sub_id)
                .cloned()
                .filter(&valid)
                .or_else(|| cx.state.rel.indexes.subtree_get(sub_id).filter(&valid));
        let (entry, was_hit) = match hit {
            Some(e) => (e, true),
            None => {
                let (all, map, deps, tainted) =
                    scan_tracked(cx, c, env, r, t, want.is_some(), false);
                let data = if want.is_some() {
                    Bucket::Keyed(
                        map.into_iter()
                            .map(|(k, ls)| (k, ls.into_boxed_slice()))
                            .collect(),
                    )
                } else {
                    Bucket::All(all.into_boxed_slice())
                };
                let entry = Arc::new(SubtreeSlice {
                    tree_ver,
                    deps,
                    data,
                });
                if tainted {
                    cx.s.local_subtrees.insert(sub_id, entry.clone());
                } else {
                    cx.state.rel.indexes.subtree_insert(sub_id, entry.clone());
                }
                (entry, false)
            }
        };
        cx.read_key(DepKey::Tree(r.tree));
        entry.deps.iter().for_each(|&(k, _)| cx.read_key(k));
        record_reach(cx, was_hit);
        match (&entry.data, want.as_deref()) {
            (Bucket::All(all), None) => out.extend(all.iter().map(|&l| Val::Node(l))),
            (Bucket::Keyed(map), Some(ks)) => emit_bucket(&mut out, Some(ks), &[], map),
            _ => {}
        }
    }
    dedup(out)
}

pub fn sync_stale_indexes(program: &Program, pi: usize, state: &mut State) {
    let slots: Vec<(u64, Arc<RwLock<SetIndex>>, usize)> = state
        .rel
        .indexes
        .sets
        .read()
        .expect("set_indexes")
        .iter()
        .filter_map(|(&id, slot)| {
            let idx = slot.read().expect("set_index");
            let set_ver = state.rel.version(DepKey::Set(idx.query.set_sym));
            (!idx.is_fresh(state.rel.rev, pi as u16, set_ver))
                .then(|| (id, slot.clone(), idx.query.scope))
        })
        .collect();
    for (idx_id, slot, scope) in slots {
        let touched = {
            let mut cx = Cx::new(program, state, u32::MAX, pi as u16, scope, true);
            sync_set_index(&mut cx, &slot).1
        };
        touched
            .into_iter()
            .for_each(|k| state.rel.bump(DepKey::index(idx_id, k)));
    }
}

fn sync_set_index(cx: &mut Cx<'_>, slot: &RwLock<SetIndex>) -> (usize, FxHashSet<u32>) {
    let (rev, phase) = (cx.state.rel.rev, cx.phase_idx);
    {
        let idx = slot.read().expect("set_index");
        if idx.is_fresh(
            rev,
            phase,
            cx.state.rel.version(DepKey::Set(idx.query.set_sym)),
        ) {
            return (0, FxHashSet::default());
        }
    }
    let mut idx = slot.write().expect("set_index");
    let set_ver = cx.state.rel.version(DepKey::Set(idx.query.set_sym));
    if idx.is_fresh(rev, phase, set_ver) {
        return (0, FxHashSet::default());
    }
    let sees = &cx.program.scopes[cx.scope].sees;
    let members: Vec<_> = cx.state.set_members(idx.query.set_sym, sees).collect();
    let stale = |i: &SetIndex, ti: u32, ver: u32| {
        i.per_tree
            .get(&ti)
            .is_none_or(|s| !s.valid(ver, |k| cx.dep_version(k)))
    };
    let (existed, mut rebuilt, mut touched) = (idx.is_built(), 0usize, FxHashSet::default());
    if !existed
        || idx.set_ver != set_ver
        || idx.per_tree.len() != members.len()
        || (idx.has_extra && members.iter().any(|&(ti, _, ver)| stale(&idx, ti, ver)))
    {
        let live_ids: FxHashSet<u32> = members.iter().map(|&(ti, _, _)| ti).collect();
        let dead: Vec<u32> = idx
            .per_tree
            .keys()
            .copied()
            .filter(|ti| !live_ids.contains(ti))
            .collect();
        for ti in dead {
            rebuilt += usize::from(idx.drop_tree(ti, &mut touched));
        }
        let todo: Vec<_> = members
            .iter()
            .copied()
            .filter(|&(ti, _, ver)| stale(&idx, ti, ver))
            .collect();
        let (q, keyed) = (&idx.query, idx.keyed);
        let build_one = |&(ti, root_id, ver): &(u32, u32, u32)| {
            let mut sub = Cx::new(cx.program, cx.state, u32::MAX, phase, cx.scope, true);
            let mut sub_env = q.env.clone();
            let (all, map, deps, _) = scan_tracked(
                &mut sub,
                &q.call,
                &mut sub_env,
                Loc::new(ti, root_id),
                &q.elem,
                keyed,
                true,
            );
            (ti, ver, all, map, deps)
        };
        let built: Vec<_> = if todo.len() >= 64
            && !cx.state.cfg.reference
            && rayon::current_thread_index().is_none()
        {
            todo.par_iter()
                .filter(|_| !cx.aborted())
                .map(build_one)
                .collect()
        } else {
            todo.iter()
                .take_while(|_| !cx.aborted() && !cx.s.cut)
                .map(build_one)
                .collect()
        };
        for (ti, ver, all, map, deps) in built {
            rebuilt += 1;
            idx.put_tree(ti, ver, all, map, deps, &mut touched);
        }
        if !keyed && rebuilt > 0 {
            idx.all = members
                .iter()
                .filter_map(|&(ti, _, _)| idx.per_tree.get(&ti))
                .flat_map(|s| match &s.data {
                    Bucket::All(a) => a.as_ref(),
                    Bucket::Keyed(_) => &[],
                })
                .copied()
                .collect();
        }
        idx.has_extra = idx.per_tree.values().any(|s| !s.deps.is_empty());
        idx.set_ver = set_ver;
    }
    (idx.verified_at, idx.built_phase) = (rev, phase);
    (
        rebuilt,
        if existed {
            touched
        } else {
            FxHashSet::default()
        },
    )
}
