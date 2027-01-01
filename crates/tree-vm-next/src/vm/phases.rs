use std::cmp::Reverse;
use std::ops::Range;
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val};
use crate::session::rel::{PreparedEdges, prepare_edges};
use crate::session::{DepKey, Session};
use crate::sink::{CacheSnapshot, Event, Signals};
use crate::sst::to_bytes;
use crate::tree::{ColdData, NONE, Tree};
use crate::vm::machine::{Vm, eval_detached};
use crate::vm::pat::match_pat;
use crate::vm::view::{BoundPlan, DepFrame, LazyIndex, OutcomeCounts, View, Writes};

fn group_nodes(session: &Session, ids: impl IntoIterator<Item = u32>) -> FxHashMap<u32, u64> {
    let mut out: FxHashMap<u32, u64> = FxHashMap::default();
    for id in ids {
        let entry = &session.items[id as usize];
        *out.entry(session.scope_group(entry.scope)).or_insert(0) += u64::from(entry.nodes);
    }
    out
}

fn flush_budget(session: &mut Session, signals: &Signals) {
    if let Ok(ops) = session.flush_if_over_budget() {
        for op in ops {
            signals.send(Event::SstOp(op));
        }
    }
}

fn timed<R>(profiling: bool, acc: &mut u64, f: impl FnOnce() -> R) -> R {
    let started = profiling.then(Instant::now);
    let out = f();
    if let Some(started) = started {
        *acc += started.elapsed().as_nanos() as u64;
    }
    out
}

struct ItemResult {
    item_id: u32,
    tree: Option<Box<(Tree, Option<ColdData>)>>,
    tags: Vec<(u32, Sym, Val)>,
    payload: (Vec<u8>, Vec<u8>, PreparedEdges),
    tagged: Vec<Sym>,
    counts: OutcomeCounts,
    mutated: bool,
    cut_reason: &'static str,
    ns: u64,
}

#[derive(Default)]
struct PhaseAcc {
    laps: usize,
    total_items: usize,
    eval_ns: u64,
    apply_ns: u64,
    flush_ns: u64,
    commit_ns: u64,
    counts: OutcomeCounts,
    timed_out: bool,
}

enum PhaseState {
    Start,
    Lap { candidates: Vec<u32>, acc: PhaseAcc },
    Done(PhaseAcc),
}

pub fn any_match(
    plan: &BoundPlan,
    session: &Session,
    item_id: u32,
    scope: usize,
    pat_id: u32,
) -> bool {
    let noop = Signals::noop();
    let view = View {
        plan,
        session,
        signals: &noop,
        indexes: &[],
        phase_idx: 0,
        scope,
        cache_memos: false,
    };
    let mut writes = Writes::new(plan, session, u32::MAX, 0, false, None, None);
    let tree = view.tree_arc(&mut writes, item_id);
    let mut stack = Vec::new();
    tree.order(tree.root).into_iter().any(|node_id| {
        stack.clear();
        match_pat(
            &view,
            &mut writes,
            &mut stack,
            pat_id,
            0,
            0,
            Loc::new(item_id, node_id),
            None,
            false,
            &mut |w, f, a| eval_detached(&view, w, f, a),
        )
        .is_some()
    })
}

pub fn run_pipeline(plan: &BoundPlan, session: &mut Session, signals: &Signals) {
    run_phases(plan, 0..plan.program.phases.len(), session, signals);
}

pub fn run_local_tree(
    plan: &BoundPlan,
    session: &Session,
    item_id: u32,
    scope: u32,
    tree: Tree,
) -> (Tree, Option<ColdData>, Option<Vec<u8>>) {
    let noop = Signals::noop();
    let result = run_one(
        plan,
        0,
        session,
        &noop,
        &[],
        item_id,
        Some((scope as usize, tree)),
        None,
    );
    let (tree, cold) = *result.tree.expect("local tree");
    let deps = result.cut_reason.is_empty().then_some(result.payload.0);
    (tree, cold, deps)
}

#[allow(clippy::too_many_arguments)]
fn run_one(
    plan: &BoundPlan,
    phase_idx: usize,
    session: &Session,
    signals: &Signals,
    indexes: &[LazyIndex],
    item_id: u32,
    initial: Option<(usize, Tree)>,
    phase_deadline: Option<Instant>,
) -> ItemResult {
    let phase = &plan.program.phases[phase_idx];
    let started = (session.cfg.budget_ms > 0
        || !phase.tree_budget.is_empty()
        || phase_deadline.is_some()
        || signals.is_profiling())
    .then(Instant::now);
    let is_initial = initial.is_some();
    let (host_scope, mut initial_tree) = match initial {
        Some((scope, tree)) => (scope, Some(tree)),
        None => (session.items[item_id as usize].scope as usize, None),
    };
    if let Some(tree) = initial_tree.as_mut()
        && !tree.long_strings.is_empty()
    {
        session.register_long_strings(&tree.long_strings);
        tree.long_strings.clear();
    }
    let mut writes = Writes::new(
        plan,
        session,
        item_id,
        phase_idx as u16,
        true,
        initial_tree,
        phase_deadline,
    );
    let mut view = View {
        plan,
        session,
        signals,
        indexes,
        phase_idx: phase_idx as u16,
        scope: host_scope,
        cache_memos: !phase.exclusive,
    };
    let mut vm = Vm::default();
    writes.read_key(DepKey::Source(item_id));
    if session.aborted() {
        writes.cut_reason = "abort";
    } else if phase_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        writes.cut_reason = "phase_timeout";
    } else {
        for stage in 0..=phase.max_stage {
            if writes.is_cut() {
                break;
            }
            let mut regions = vec![(NONE, host_scope, None)];
            let mut executed = FxHashSet::default();
            let mut idx = 0;
            while let Some(&(start, scope, outer)) = regions.get(idx) {
                let at = Loc::new(item_id, start);
                for (pass_scope, mounted) in outer
                    .map(|outer| (outer, true))
                    .into_iter()
                    .chain([(scope, false)])
                {
                    for pass in plan.program.passes[pass_scope][phase_idx]
                        .iter()
                        .filter(|pass| {
                            pass.stage == stage
                                && pass.mounted == mounted
                                && executed.insert((start, &pass.name))
                        })
                    {
                        view.scope = pass_scope;
                        while !writes.is_cut()
                            && vm.run_pass(&view, &mut writes, at, pass)
                            && pass.repeat
                        {}
                    }
                }
                if idx == 0 {
                    for &(mount_node, mount_scope) in
                        &view.tree(&mut writes, item_id).mounts.clone()
                    {
                        regions.push((mount_node, mount_scope as usize, Some(host_scope)));
                    }
                }
                idx += 1;
            }
        }
    }
    let deps = writes.take_deps(&view, DepFrame::default());
    let cut = writes.is_cut();
    let tree = (!cut || is_initial)
        .then(|| writes.local.take().map(|(_, t)| *t))
        .flatten()
        .map(|mut tree| {
            let cold = tree.freeze(item_id, is_initial);
            Box::new((tree, cold))
        });
    let (wrote, out, tagged, tags) = if cut {
        let kept = if writes.cut_reason == "abort" {
            Vec::new()
        } else {
            std::mem::take(&mut writes.wrote)
        };
        (kept, Vec::new(), Vec::new(), Vec::new())
    } else {
        (
            std::mem::take(&mut writes.wrote),
            std::mem::take(&mut writes.out),
            writes.tagged.iter().copied().collect(),
            writes
                .tags
                .drain()
                .map(|((node, key), val)| (node, key, val))
                .collect(),
        )
    };
    let edges = if phase.writes_edges {
        prepare_edges(phase_idx as u16, item_id, wrote)
    } else {
        (Vec::new(), None, Default::default())
    };
    let mut deps: Vec<_> = deps
        .into_iter()
        .filter(|&(key, _)| match key {
            DepKey::Tree(tree) if tree == item_id => !phase.exclusive,
            DepKey::Tag(tree, tag) if tree == item_id => {
                !phase.exclusive && (cut || !writes.tagged.contains(&tag))
            }
            _ => true,
        })
        .collect();
    deps.sort_unstable_by_key(|&(key, _)| key);
    let d_bytes = lz4_flex::compress_prepend_size(&to_bytes(&deps));
    let ns = started.map_or(0, |t| t.elapsed().as_nanos() as u64);
    if signals.is_profiling() && !is_initial {
        signals.send(Event::Item {
            phase: phase.name.clone(),
            item: session.items[item_id as usize].name.clone(),
            reason: writes.cut_reason,
            ns,
        });
    }
    ItemResult {
        item_id,
        tree,
        tags,
        payload: (d_bytes, out, edges),
        tagged,
        counts: writes.counts,
        mutated: writes.mutated,
        cut_reason: writes.cut_reason,
        ns,
    }
}

impl PhaseState {
    #[allow(clippy::too_many_arguments)]
    fn step(
        self,
        plan: &BoundPlan,
        phase_idx: usize,
        session: &mut Session,
        signals: &Signals,
        group_filter: Option<&FxHashSet<u32>>,
        live_indexes: &[LazyIndex],
        base_phase_limit: u16,
        phase_deadline: Option<Instant>,
    ) -> Self {
        let phase = &plan.program.phases[phase_idx];
        let profiling = signals.is_profiling();
        match self {
            Self::Start => {
                let skip_local = phase_idx == 0 && phase.local;
                let candidates: Vec<u32> = session
                    .items
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, entry)| {
                        (entry.alive
                            && phase.walks.contains(&entry.set)
                            && group_filter
                                .is_none_or(|gs| gs.contains(&session.scope_group(entry.scope)))
                            && !(skip_local && entry.local_done))
                            .then_some(idx as u32)
                    })
                    .collect();
                if candidates.is_empty() || session.aborted() {
                    return Self::Done(PhaseAcc::default());
                }
                session.clear_memo();
                Self::Lap {
                    candidates,
                    acc: PhaseAcc::default(),
                }
            }
            Self::Lap {
                candidates,
                mut acc,
            } => {
                if session.aborted() || acc.timed_out {
                    return Self::Done(acc);
                }
                let cold_phase = acc.laps == 0 && (phase_idx as u16) >= base_phase_limit;
                let mut stale: Vec<u32> = if cold_phase {
                    candidates.clone()
                } else {
                    candidates
                        .par_iter()
                        .copied()
                        .filter(|&id| session.item_is_stale(phase_idx as u16, id))
                        .collect()
                };
                if stale.is_empty() {
                    return Self::Done(acc);
                }
                acc.laps += 1;
                let gn = group_nodes(session, stale.iter().copied());
                stale.sort_unstable_by_key(|&id| {
                    let entry = &session.items[id as usize];
                    let group = session.scope_group(entry.scope);
                    (Reverse(gn[&group]), group, Reverse(entry.nodes), id)
                });
                acc.total_items += stale.len();
                let mut deltas = Vec::new();
                let wave = session.store.budget().wave_size.max(256);
                let chunk_size = if phase.exclusive { wave } else { wave * 4 };
                let parallel = stale.len() >= 16;
                let mut chunks = stale.chunks(chunk_size).peekable();
                while let Some(chunk) = chunks.next() {
                    if session.aborted() {
                        break;
                    }
                    if phase_deadline.is_some_and(|d| Instant::now() >= d) {
                        acc.timed_out = true;
                        break;
                    }
                    let eval_id = |&id: &u32| {
                        run_one(
                            plan,
                            phase_idx,
                            session,
                            signals,
                            live_indexes,
                            id,
                            None,
                            phase_deadline,
                        )
                    };
                    let results: Vec<ItemResult> = timed(profiling, &mut acc.eval_ns, || {
                        if parallel {
                            chunk.par_iter().map(eval_id).collect()
                        } else {
                            chunk
                                .iter()
                                .take_while(|_| {
                                    !session.aborted()
                                        && !phase_deadline.is_some_and(|d| Instant::now() >= d)
                                })
                                .map(eval_id)
                                .collect()
                        }
                    });
                    if phase_deadline.is_some_and(|d| Instant::now() >= d) {
                        acc.timed_out = true;
                    }
                    timed(profiling, &mut acc.apply_ns, || {
                        let rev_before = session.rel.rev;
                        for result in results {
                            let id = result.item_id;
                            if let Some(boxed) = result.tree {
                                let (tree, cold) = *boxed;
                                if result.mutated {
                                    session.items[id as usize].version += 1;
                                    let (set, scope) = (
                                        session.items[id as usize].set,
                                        session.items[id as usize].scope,
                                    );
                                    session.rel.widen_edge_kinds(id);
                                    session.rel.bump(DepKey::Tree(id));
                                    session.bump_set(set, scope);
                                }
                                session.store_frozen_tree(id, tree, cold, None);
                            }
                            for (node, key, val) in result.tags {
                                session.tags.insert(Loc::new(id, node), key, val);
                            }
                            if result.cut_reason == "phase_timeout" {
                                acc.timed_out = true;
                            } else if !result.cut_reason.is_empty()
                                && result.cut_reason != "abort"
                                && !profiling
                            {
                                signals.send(Event::Item {
                                    phase: phase.name.clone(),
                                    item: session.items[id as usize].name.clone(),
                                    reason: result.cut_reason,
                                    ns: result.ns,
                                });
                            }
                            for &tag_key in &result.tagged {
                                session.rel.bump(DepKey::Tag(id, tag_key));
                            }
                            for (dst, src) in acc.counts.iter_mut().zip(result.counts) {
                                *dst += src;
                            }
                            session.write_item(
                                phase_idx as u16,
                                id,
                                cold_phase,
                                result.payload,
                                &mut deltas,
                            );
                        }
                        if chunks.peek().is_some() && session.rel.rev != rev_before {
                            session.clear_memo();
                        }
                    });
                    timed(profiling, &mut acc.flush_ns, || {
                        flush_budget(session, signals)
                    });
                }
                let flips = if phase.writes_edges && !deltas.is_empty() {
                    timed(profiling, &mut acc.commit_ns, || {
                        session
                            .rel
                            .commit_with(&mut session.store, &deltas, cold_phase)
                            .expect("commit edges")
                    })
                } else {
                    0
                };
                if flips == 0 || !phase.fixpoint {
                    return Self::Done(acc);
                }
                session.clear_memo();
                Self::Lap { candidates, acc }
            }
            done @ Self::Done(_) => done,
        }
    }
}

fn plan_batches(
    plan: &BoundPlan,
    session: &Session,
    multi_phase: bool,
) -> Vec<Option<FxHashSet<u32>>> {
    if !multi_phase {
        return vec![None];
    }
    let mut groups_map = group_nodes(
        session,
        session
            .items
            .iter()
            .enumerate()
            .filter_map(|(i, e)| e.alive.then_some(i as u32)),
    );
    let has_root = groups_map.remove(&0).is_some();
    if groups_map.len() <= 1 {
        return vec![None];
    }
    let mut out = Vec::new();
    if has_root {
        out.push(Some(FxHashSet::from_iter([0u32])));
    }
    let all_scopes = plan.program.scope_sees.len();
    let mut groups: Vec<(u32, u64)> = groups_map.into_iter().collect();
    groups.sort_unstable_by_key(|&(group, nodes)| {
        let wide = plan
            .program
            .scope_sees
            .get(group as usize)
            .is_some_and(|sees| sees.len() == all_scopes);
        (wide, nodes, group)
    });
    let budget_nodes = (session.store.budget().share(45) / 64).max(1) as u64;
    let (mut cur, mut cur_nodes) = (FxHashSet::default(), 0u64);
    for (group, nodes) in groups {
        if !cur.is_empty() && cur_nodes.saturating_add(nodes) > budget_nodes {
            out.push(Some(std::mem::take(&mut cur)));
            cur_nodes = 0;
        }
        cur.insert(group);
        cur_nodes = cur_nodes.saturating_add(nodes);
    }
    if !cur.is_empty() {
        out.push(Some(cur));
    }
    out
}

pub fn run_phases(plan: &BoundPlan, range: Range<usize>, session: &mut Session, signals: &Signals) {
    if session.scope_groups.is_empty() && !plan.program.scope_sees.is_empty() {
        session.set_scope_groups(&plan.program);
    }
    session.rel.used_edge_slots = plan.program.used_edge_slots.clone();
    session.reset_memo_stats(plan.program.funcs.len());
    let profiling = signals.is_profiling();
    if profiling {
        session.set_profiling(true);
    }
    let end = range.end.min(plan.program.phases.len());
    let base_phase_limit = session.phase_limit;
    let batches = plan_batches(plan, session, end.saturating_sub(range.start) > 1);
    let batched = batches.len() > 1;
    let mut scope_deadlines: FxHashMap<String, Instant> = FxHashMap::default();
    let mut scope_timed_out: FxHashSet<String> = FxHashSet::default();
    for batch in &batches {
        if session.aborted() {
            break;
        }
        let mut live_indexes: Vec<LazyIndex> = (0..plan.program.indexes.len())
            .map(|_| LazyIndex::default())
            .collect();
        for phase_idx in range.start..end {
            if session.aborted() {
                break;
            }
            let phase = &plan.program.phases[phase_idx];
            let scope_key = &phase.scope_budget;
            let phase_deadline = (!scope_key.is_empty())
                .then(|| session.cfg.budgets.get(scope_key).copied())
                .flatten()
                .filter(|&ms| ms > 0)
                .map(|ms| {
                    *scope_deadlines
                        .entry(scope_key.clone())
                        .or_insert_with(|| Instant::now() + Duration::from_millis(ms))
                });
            let started = Instant::now();
            let caches_before: Option<Vec<CacheSnapshot>> =
                profiling.then(|| session.cache_snapshots());
            let mut state = PhaseState::Start;
            let acc = loop {
                state = state.step(
                    plan,
                    phase_idx,
                    session,
                    signals,
                    batch.as_ref(),
                    &live_indexes,
                    base_phase_limit,
                    phase_deadline,
                );
                if let PhaseState::Done(acc) = state {
                    break acc;
                }
            };
            for &drop_idx in &phase.drop_indexes {
                if let Some(slot) = live_indexes.get_mut(drop_idx as usize) {
                    *slot = LazyIndex::default();
                }
            }
            if let Some(before) = caches_before {
                for (after, prev) in session.cache_snapshots().into_iter().zip(before) {
                    signals.send(Event::Cache {
                        phase: phase.name.clone(),
                        snap: after.delta(&prev),
                    });
                }
            }
            let memos = session.memo.count();
            session.clear_memo();
            signals.send(Event::PhaseEnd {
                phase: phase.name.clone(),
                mode: if phase.exclusive {
                    "exclusive"
                } else {
                    "shared"
                },
                items: acc.total_items,
                laps: acc.laps,
                edges: session.rel.live_edges,
                memos,
                hits: acc.counts[0],
                misses: acc.counts[1],
                cycles: acc.counts[2],
                ns: started.elapsed().as_nanos() as u64,
                eval_ns: acc.eval_ns,
                apply_ns: acc.apply_ns,
                flush_ns: acc.flush_ns,
                commit_ns: acc.commit_ns,
            });
            if acc.timed_out && !scope_key.is_empty() && scope_timed_out.insert(scope_key.clone()) {
                let ms = session.cfg.budgets.get(scope_key).copied().unwrap_or(0);
                signals.send(Event::Item {
                    phase: phase.name.clone(),
                    item: String::new(),
                    reason: "phase_timeout",
                    ns: ms.saturating_mul(1_000_000),
                });
            }
            if !batched && !session.aborted() {
                session.phase_limit = session.phase_limit.max((phase_idx + 1) as u16);
                session.completed_phase = phase_idx + 1;
            }
            flush_budget(session, signals);
        }
        if batched {
            session.clear_memo();
        }
    }
    if batched && !session.aborted() {
        session.phase_limit = session.phase_limit.max(end as u16);
        session.completed_phase = end;
    }
    if profiling {
        session.set_profiling(false);
    }
    signals.send(Event::Halted {
        completed_phase: session.completed_phase,
        aborted: session.aborted(),
    });
}
