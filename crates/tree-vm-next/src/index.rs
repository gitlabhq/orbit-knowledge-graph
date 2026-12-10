use std::hash::BuildHasher;
use std::sync::{Arc, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::eval::{Cx, Program};
use crate::ir::{Call, Elem, Env, Expr, Outcome, root_path};
use crate::store::{DepKey, SetIndex, SetSlice, State, SubSlice};
use crate::val::{Loc, Val, Vals, dedup, kind_bit, live};

pub fn options(c: &Call, mut depth: usize) -> (Option<&Expr>, usize, Option<&Elem>) {
    let (mut lam, mut stop) = (None, None);
    for a in c.args.iter().skip(2) {
        match a {
            Expr::Lambda(..) => lam = Some(a),
            Expr::Lit(v) if let Some(Val::Int(n)) = v.first() => depth = *n as usize,
            Expr::Term(t) => stop = Some(&**t),
            _ => {}
        }
    }
    (lam, depth, stop)
}

fn sig(cx: &Cx<'_>, c: &Call, env: &Env, head: Val) -> u64 {
    let mut s: SmallVec<[Val; 4]> = SmallVec::from_slice(&[
        Val::Int(c as *const Call as i64),
        head,
        Val::Int(cx.scope as i64),
    ]);
    for (n, vs) in env
        .iter()
        .filter(|x| x.0 != cx.program.root && c.free.contains(&x.0))
    {
        s.push(Val::Sym(*n));
        s.extend(vs.iter().copied());
        s.push(Val::Stop);
    }
    FxBuildHasher.hash_one(&s)
}

fn emit<S: AsRef<[Loc]>>(out: &mut Vals, want: Option<&[u32]>, map: &FxHashMap<u32, S>) {
    for k in want.unwrap_or(&[0]) {
        if let Some(ls) = map.get(k) {
            out.extend(ls.as_ref().iter().copied().map(Val::Node));
        }
    }
}

fn scan(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &mut Env,
    r: Loc,
    t: &Elem,
    keyed: bool,
) -> FxHashMap<u32, Vec<Loc>> {
    let (by, (_, depth, stop), root) = (c.named("by"), options(c, usize::MAX), cx.program.root);
    let (d, kinds) = root_path(t, root, &cx.program.scopes[cx.scope].data);
    let mask = kinds
        .as_ref()
        .map_or(0, |ks| ks.iter().fold(0u64, |a, &k| a | kind_bit(k)));
    let mut out = FxHashMap::<u32, Vec<Loc>>::default();
    if mask != 0
        && cx
            .tree(r.tree)
            .subtree_mask
            .get(r.node as usize)
            .is_some_and(|&m| m & mask == 0)
    {
        return out;
    }
    let mut e: Env = env
        .iter()
        .filter(|x| x.0 != root && c.free.contains(&x.0))
        .cloned()
        .collect();
    let (base, mark, scoped, mut stack) = (e.len(), env.len(), depth == 1, vec![r]);
    while let Some(l) = stack.pop() {
        env.truncate(mark);
        let kind = cx.node(l).kind();
        let shut = l != r
            && (scoped && cx.program.scope_kinds.contains(&kind)
                || stop.is_some_and(|s| cx.matches(s, l, env)));
        if !shut {
            let at = stack.len();
            let tr = cx.tree(l.tree);
            for k in tr.kids(l.node) {
                if mask == 0
                    || tr
                        .subtree_mask
                        .get(k as usize)
                        .is_none_or(|&m| m & mask != 0)
                {
                    stack.push(Loc::new(l.tree, k));
                }
            }
            stack[at..].reverse();
        }
        e.truncate(base);
        if d > 0 {
            e.push((root, Val::Node(l).one()));
        }
        if kinds.as_ref().is_some_and(|k| !k.contains(&kind))
            || !cx.up(l, d).is_some_and(|a| cx.matches(t, a, &mut e))
        {
            continue;
        }
        if !keyed {
            out.entry(0).or_default().push(l);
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
            let list = out.entry(cx.symbol(g)).or_default();
            if list.last() != Some(&l) {
                list.push(l);
            }
        }
    }
    env.truncate(mark);
    out
}

fn fresh(i: &SetIndex, rev: u32, phase: u16, sv: u32) -> bool {
    i.built_phase != u16::MAX
        && !(i.has_extra && i.built_phase != phase)
        && (i.verified_at == rev || (i.set_ver == sv && !i.has_extra))
}

fn purge(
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

pub fn lookup(cx: &mut Cx<'_>, c: &Call, env: &mut Env, from: &Vals, t: &Arc<Elem>) -> Vals {
    let want = c.named("key").map(|k| {
        cx.eval(k, env)
            .iter()
            .map(|&x| cx.symbol(x))
            .collect::<Vec<_>>()
    });
    let (mut out, cached, rslot) = (
        Vals::new(),
        cx.track_deps && !cx.state.cfg.reference,
        cx.program.functions.len() as u32,
    );
    for v in live(from) {
        if cached && let Val::Sym(set_sym) = v {
            let id = sig(cx, c, env, v);
            let slot = cx.state.rel.set_index(id, || SetIndex {
                set_sym,
                scope: cx.scope,
                call: c.clone(),
                elem: Arc::clone(t),
                env: env.clone(),
                verified_at: 0,
                built_phase: u16::MAX,
                set_ver: 0,
                keyed: want.is_some(),
                has_extra: false,
                per_tree: FxHashMap::default(),
                buckets: FxHashMap::default(),
            });
            let (rebuilt, _) = sync_set(cx, &slot);
            match want.as_deref() {
                None => cx.read_key(DepKey::Set(set_sym)),
                Some(ks) => ks.iter().for_each(|&w| cx.read_key(DepKey::index(id, w))),
            }
            emit(
                &mut out,
                want.as_deref(),
                &slot.read().expect("set_index").buckets,
            );
            cx.record(
                rslot,
                if rebuilt == 0 {
                    Outcome::Hit
                } else {
                    Outcome::Miss
                },
                0,
            );
            continue;
        }
        let Some(r) = v.loc().filter(|_| cached) else {
            for r in cx.roots(&[v]) {
                emit(
                    &mut out,
                    want.as_deref(),
                    &scan(cx, c, env, r, t, want.is_some()),
                );
            }
            continue;
        };
        let (id, ver) = (
            sig(cx, c, env, Val::Node(r)),
            cx.dep_version(DepKey::Tree(r.tree)),
        );
        let ok =
            |e: &Arc<SubSlice>| e.ver == ver && e.deps.iter().all(|&(k, v)| cx.dep_version(k) == v);
        let hit =
            cx.s.local_subtrees
                .get(&id)
                .cloned()
                .filter(&ok)
                .or_else(|| cx.state.rel.sub_get(id).filter(&ok));
        let (entry, was_hit) = match hit {
            Some(e) => (e, true),
            None => {
                let f = cx.push_dep_frame();
                let map = scan(cx, c, env, r, t, want.is_some());
                let mut deps = cx.take_deps(f);
                let tainted = deps
                    .keys()
                    .any(|&k| cx.dep_version(k) != cx.state.rel.version(k));
                deps.remove(&DepKey::Tree(r.tree));
                let e = Arc::new(SubSlice {
                    ver,
                    buckets: map
                        .into_iter()
                        .map(|(k, ls)| (k, ls.into_boxed_slice()))
                        .collect(),
                    deps: deps.drain().collect(),
                });
                if tainted {
                    cx.s.local_subtrees.insert(id, e.clone());
                } else {
                    cx.state.rel.sub_put(id, e.clone());
                }
                (e, false)
            }
        };
        cx.read_key(DepKey::Tree(r.tree));
        entry.deps.iter().for_each(|&(k, _)| cx.read_key(k));
        cx.record(rslot, if was_hit { Outcome::Hit } else { Outcome::Miss }, 0);
        emit(&mut out, want.as_deref(), &entry.buckets);
    }
    dedup(out)
}

pub fn sync_stale_indexes(program: &Program, pi: usize, state: &mut State) {
    let slots: Vec<_> = {
        let g = state.rel.set_indexes.read().expect("set_indexes");
        g.iter()
            .filter_map(|(&id, slot)| {
                let idx = slot.read().expect("set_index");
                let sv = state.rel.version(DepKey::Set(idx.set_sym));
                (!fresh(&idx, state.rel.rev, pi as u16, sv)).then(|| (id, slot.clone(), idx.scope))
            })
            .collect()
    };
    for (id, slot, scope) in slots {
        let touched = sync_set(
            &mut Cx::new(program, state, u32::MAX, pi as u16, scope, true),
            &slot,
        )
        .1;
        touched
            .into_iter()
            .for_each(|k| state.rel.bump(DepKey::index(id, k)));
    }
}

fn sync_set(cx: &mut Cx<'_>, slot: &RwLock<SetIndex>) -> (usize, FxHashSet<u32>) {
    let (rev, phase) = (cx.state.rel.rev, cx.phase_idx);
    {
        let idx = slot.read().expect("set_index");
        if fresh(
            &idx,
            rev,
            phase,
            cx.state.rel.version(DepKey::Set(idx.set_sym)),
        ) {
            return (0, FxHashSet::default());
        }
    }
    let mut idx = slot.write().expect("set_index");
    let sv = cx.state.rel.version(DepKey::Set(idx.set_sym));
    if fresh(&idx, rev, phase, sv) {
        return (0, FxHashSet::default());
    }
    let members: Vec<_> = cx
        .state
        .set_members(idx.set_sym, &cx.program.scopes[cx.scope].sees)
        .collect();
    let stale = |i: &SetIndex, ti: u32, ver: u32| {
        i.per_tree
            .get(&ti)
            .is_none_or(|s| s.ver != ver || s.deps.iter().any(|&(k, v)| cx.dep_version(k) != v))
    };
    let (existed, mut rebuilt, mut touched) =
        (idx.built_phase != u16::MAX, 0usize, FxHashSet::default());
    if !existed
        || idx.set_ver != sv
        || idx.per_tree.len() != members.len()
        || (idx.has_extra && members.iter().any(|&(ti, _, v)| stale(&idx, ti, v)))
    {
        let live: FxHashSet<u32> = members.iter().map(|&(ti, _, _)| ti).collect();
        for ti in idx
            .per_tree
            .keys()
            .copied()
            .filter(|ti| !live.contains(ti))
            .collect::<Vec<_>>()
        {
            if let Some(old) = idx.per_tree.remove(&ti) {
                rebuilt += 1;
                purge(&mut idx.buckets, &old.keys, ti, &mut touched);
            }
        }
        let todo: Vec<_> = members
            .iter()
            .copied()
            .filter(|&(ti, _, v)| stale(&idx, ti, v))
            .collect();
        let (call, elem, qenv, keyed) = (&idx.call, &idx.elem, &idx.env, idx.keyed);
        let one = |&(ti, root, ver): &(u32, u32, u32)| {
            let mut sub = Cx::new(cx.program, cx.state, u32::MAX, phase, cx.scope, true);
            let mut env = qenv.clone();
            let map = scan(&mut sub, call, &mut env, Loc::new(ti, root), elem, keyed);
            let mut deps = sub.take_deps((0, 0, 0, 0));
            deps.retain(|k, _| !matches!(*k, DepKey::Tree(t) | DepKey::Tag(t, _) if t == ti));
            (ti, ver, map, deps.drain().collect::<Box<[_]>>())
        };
        let built: Vec<_> = if todo.len() >= 64
            && !cx.state.cfg.reference
            && rayon::current_thread_index().is_none()
        {
            todo.par_iter()
                .filter(|_| !cx.state.aborted())
                .map(one)
                .collect()
        } else {
            todo.iter()
                .take_while(|_| !cx.state.aborted() && !cx.s.cut)
                .map(one)
                .collect()
        };
        for (ti, ver, map, deps) in built {
            rebuilt += 1;
            if let Some(old) = idx.per_tree.remove(&ti) {
                purge(&mut idx.buckets, &old.keys, ti, &mut touched);
            }
            let mut keys = Vec::with_capacity(map.len());
            for (k, ls) in map {
                touched.insert(k);
                keys.push(k);
                idx.buckets.entry(k).or_default().extend(ls);
            }
            idx.per_tree.insert(
                ti,
                SetSlice {
                    ver,
                    keys: keys.into_boxed_slice(),
                    deps,
                },
            );
        }
        (idx.has_extra, idx.set_ver) = (idx.per_tree.values().any(|s| !s.deps.is_empty()), sv);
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
