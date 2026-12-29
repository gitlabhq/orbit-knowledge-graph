use std::cmp::Reverse;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val};
use crate::program::edge_bit;
use crate::session::rel::{PreparedEdges, prepare_edges};
use crate::session::{DepKey, Session};
use crate::sink::{CacheSnapshot, Event, Signals};
use crate::sst::{from_bytes, to_bytes};
use crate::tree::{ColdData, NONE, Tree};
use crate::vm::call_table::CallTable;
use crate::vm::index::index_subtree;
use crate::vm::machine::{Vm, eval_with_calls};
use crate::vm::pat::match_pat;
use crate::vm::view::{BoundPlan, DepFrame, OutcomeCounts, View, Writes};

fn group_nodes(
    plan: &BoundPlan,
    session: &Session,
    ids: impl IntoIterator<Item = u32>,
) -> FxHashMap<u32, u64> {
    let mut out: FxHashMap<u32, u64> = FxHashMap::default();
    for id in ids {
        let entry = &session.items[id as usize];
        *out.entry(plan.program.scope_group(entry.scope))
            .or_insert(0) += u64::from(entry.nodes);
    }
    out
}

fn flush_budget(session: &mut Session, signals: &Signals) -> bool {
    let Ok(ops) = session.flush_if_over_budget() else {
        return false;
    };
    let flushed = !ops.is_empty();
    for op in ops {
        signals.send(Event::SstOp(op));
    }
    flushed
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

impl ItemResult {
    fn approx_bytes(&self) -> usize {
        let tree_bytes = self.tree.as_deref().map_or(0, |(t, c)| {
            t.hot_bytes() + c.as_ref().map_or(0, ColdData::approx_bytes)
        });
        let (deps, out, (edges, w_bytes, _)) = &self.payload;
        std::mem::size_of::<Self>()
            + tree_bytes
            + self.tags.capacity() * std::mem::size_of::<(u32, Sym, Val)>()
            + deps.capacity()
            + out.capacity()
            + edges.capacity() * std::mem::size_of::<crate::session::Edge>()
            + w_bytes.as_ref().map_or(0, Vec::capacity)
    }
}

#[derive(Default)]
struct PhaseAcc {
    laps: usize,
    total_items: usize,
    eval_ns: u64,
    apply_ns: u64,
    flush_ns: u64,
    commit_ns: u64,
    peak_wave_bytes: usize,
    counts: OutcomeCounts,
    timed_out: bool,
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
        phase_idx: 0,
        scope,
        cache_memos: false,
    };
    let mut writes = Writes::new(plan, session, u32::MAX, 0, false, None, None);
    let tree = session.tree(item_id);
    let mut stack = Vec::new();
    let mut calls = CallTable::default();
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
            &mut |w, f, a| eval_with_calls(&mut calls, &view, w, f, a),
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
) -> (Tree, Option<ColdData>, Option<Vec<u8>>, PreparedEdges) {
    let noop = Signals::noop();
    let result = run_one(
        plan,
        0,
        session,
        &noop,
        item_id,
        Some((scope as usize, tree)),
        None,
        None,
    );
    let (tree, cold) = *result.tree.expect("local tree");
    let deps = result.cut_reason.is_empty().then_some(result.payload.0);
    (tree, cold, deps, result.payload.2)
}

#[allow(clippy::too_many_arguments)]
fn run_one(
    plan: &BoundPlan,
    phase_idx: usize,
    session: &Session,
    signals: &Signals,
    item_id: u32,
    initial: Option<(usize, Tree)>,
    phase_deadline: Option<Instant>,
    active_scopes: Option<&FxHashSet<u32>>,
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
    let cut = writes.is_cut();
    if cut && !is_initial {
        writes.local = None;
        writes.tags.clear();
    }
    let frozen = writes.local.take().map(|(_, mut tree)| {
        let cold = tree.freeze(item_id, is_initial).map(Arc::new);
        (Arc::new(*tree), cold)
    });
    if !session.aborted()
        && !phase.emit_indexes.is_empty()
        && !matches!(writes.cut_reason, "abort" | "phase_timeout")
    {
        if let Some((tree_arc, cold_arc)) = &frozen {
            writes.cur_tree = Some(Arc::clone(tree_arc));
            writes.cur_cold = cold_arc.clone();
        }
        let saved_cut = std::mem::take(&mut writes.cut_reason);
        if !saved_cut.is_empty() {
            writes.steps = 0;
            writes.deadline = None;
        }
        view.scope = host_scope;
        view.cache_memos = true;
        vm.calls.clear_local();
        let item_set = if is_initial {
            phase.walks[0]
        } else {
            session.items[item_id as usize].set
        };
        let root = Loc::new(item_id, view.tree(&mut writes, item_id).root);
        for &idx in &phase.emit_indexes {
            let spec = &plan.program.indexes[idx as usize];
            if spec.set == Some(item_set)
                && spec.emit_scopes.contains(&(host_scope as u32))
                && active_scopes.is_none_or(|act| spec.read_scopes.iter().any(|s| act.contains(s)))
            {
                for (key_sym, locs) in
                    index_subtree(&view, &mut writes, spec, root, &[], &mut |w, f, a| {
                        vm.run_func(&view, w, f, a).unwrap_or_default()
                    })
                {
                    for loc in locs {
                        writes.link_key(spec.kind, host_scope as u32, key_sym, loc);
                    }
                }
            }
        }
        if !saved_cut.is_empty() {
            writes.cut_reason = saved_cut;
        }
        writes.cur_tree = None;
        writes.cur_cold = None;
        writes.last_tree = Default::default();
        writes.last_cold = Default::default();
    }
    let dep_keys = writes.take_deps(DepFrame::default());
    let tree = frozen.map(|(t, c)| {
        let tree = Arc::into_inner(t).expect("unique frozen tree");
        let cold = c.map(|c| Arc::into_inner(c).expect("unique frozen cold"));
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
    let deps: Vec<_> = dep_keys
        .into_iter()
        .filter(|&key| match key {
            DepKey::Tree(tree) if tree == item_id => !phase.exclusive,
            DepKey::Tag(tree, tag) if tree == item_id => {
                !phase.exclusive && (cut || !writes.tagged.contains(&tag))
            }
            _ => true,
        })
        .map(|key| (key, view.dep_version(&writes, key)))
        .collect();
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

#[allow(clippy::too_many_arguments)]
fn run_phase(
    plan: &BoundPlan,
    phase_idx: usize,
    session: &mut Session,
    signals: &Signals,
    group_filter: Option<&FxHashSet<u32>>,
    base_phase_limit: u16,
    phase_deadline: Option<Instant>,
) -> PhaseAcc {
    let phase = &plan.program.phases[phase_idx];
    let profiling = signals.is_profiling();
    let skip_local = phase_idx == 0 && phase.local;
    let candidates: Vec<u32> = session
        .items
        .iter()
        .enumerate()
        .filter_map(|(idx, entry)| {
            (entry.alive
                && phase.walks.contains(&entry.set)
                && group_filter
                    .is_none_or(|gs| gs.contains(&plan.program.scope_group(entry.scope)))
                && !(skip_local && entry.local_done))
                .then_some(idx as u32)
        })
        .collect();
    if candidates.is_empty() || session.aborted() {
        return PhaseAcc::default();
    }
    let active_scopes: Option<FxHashSet<u32>> = (!phase.emit_indexes.is_empty()).then(|| {
        session
            .items
            .iter()
            .filter(|e| e.alive)
            .map(|e| e.scope)
            .collect()
    });
    session.clear_memo();
    let mut acc = PhaseAcc::default();
    loop {
        if session.aborted() || acc.timed_out {
            return acc;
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
            return acc;
        }
        acc.laps += 1;
        let gn = group_nodes(plan, session, stale.iter().copied());
        stale.sort_unstable_by_key(|&id| {
            let entry = &session.items[id as usize];
            let group = plan.program.scope_group(entry.scope);
            (Reverse(gn[&group]), group, Reverse(entry.nodes), id)
        });
        acc.total_items += stale.len();
        let mut deferred_chunks: Vec<Vec<u8>> = Vec::new();
        let mut self_dirty = false;
        let mut flushed_edges = false;
        let wave = session.store.budget().wave_size.max(32);
        let wave_nodes = (session.store.budget().total_bytes / 512).clamp(262_144, 4_194_304);
        let parallel = stale.len() > 1;
        let mut pos = 0;
        while pos < stale.len() {
            let start = pos;
            let mut nodes = 0usize;
            while pos < stale.len() && pos - start < wave {
                let n = session.items[stale[pos] as usize].nodes.max(1) as usize;
                if pos > start && nodes + n > wave_nodes {
                    break;
                }
                nodes += n;
                pos += 1;
            }
            let chunk = &stale[start..pos];
            let has_more = pos < stale.len();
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
                    id,
                    None,
                    phase_deadline,
                    active_scopes.as_ref(),
                )
            };
            let results: Vec<ItemResult> = timed(profiling, &mut acc.eval_ns, || {
                if parallel {
                    chunk.par_iter().map(eval_id).collect()
                } else {
                    vec![eval_id(&chunk[0])]
                }
            });
            if phase_deadline.is_some_and(|d| Instant::now() >= d) {
                acc.timed_out = true;
            }
            if profiling {
                let res_bytes: usize = results.iter().map(ItemResult::approx_bytes).sum();
                acc.peak_wave_bytes = acc.peak_wave_bytes.max(res_bytes);
            }
            let mut wave_deltas = Vec::new();
            let mut wave_dirty = false;
            timed(profiling, &mut acc.apply_ns, || {
                let rev_before = session.rel.rev;
                for result in results {
                    let id = result.item_id;
                    if let Some(boxed) = result.tree {
                        let (tree, cold) = *boxed;
                        if result.mutated {
                            session.items[id as usize].version += 1;
                            session.rel.widen_edge_kinds(id);
                            session.rel.bump(DepKey::Tree(id));
                        }
                        session.store_frozen_tree(id, tree, cold, None);
                    }
                    if !result.tags.is_empty() {
                        session.insert_tags(id, result.tags);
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
                        &mut wave_deltas,
                    );
                }
                wave_dirty = session.rel.rev != rev_before;
            });
            if !wave_deltas.is_empty() && phase.writes_edges {
                if phase.self_edge_mask != 0 {
                    let (deferred, immediate): (Vec<_>, Vec<_>) = wave_deltas
                        .into_iter()
                        .partition(|e| (phase.self_edge_mask & edge_bit(e.0.kind)) != 0);
                    if !deferred.is_empty() {
                        deferred_chunks.push(lz4_flex::compress_prepend_size(&to_bytes(&deferred)));
                    }
                    wave_deltas = immediate;
                }
                if !wave_deltas.is_empty() {
                    timed(profiling, &mut acc.commit_ns, || {
                        session
                            .rel
                            .commit_with(
                                &mut session.store,
                                &wave_deltas,
                                cold_phase && !flushed_edges,
                            )
                            .expect("commit edges");
                    });
                }
            }
            drop(wave_deltas);
            if wave_dirty {
                self_dirty = true;
                if has_more {
                    session.clear_memo();
                }
            }
            if timed(profiling, &mut acc.flush_ns, || {
                flush_budget(session, signals)
            }) {
                flushed_edges = true;
            }
        }
        if !deferred_chunks.is_empty() {
            if profiling {
                let def_bytes: usize = deferred_chunks.iter().map(Vec::capacity).sum();
                acc.peak_wave_bytes = acc.peak_wave_bytes.max(def_bytes);
            }
            let flips = timed(profiling, &mut acc.commit_ns, || {
                let mut total = 0;
                for blob in deferred_chunks.drain(..) {
                    let raw =
                        lz4_flex::decompress_size_prepended(&blob).expect("decompress deltas");
                    let chunk: Vec<(crate::session::Edge, bool)> =
                        from_bytes(&raw).expect("decode deltas");
                    drop(blob);
                    drop(raw);
                    total += session
                        .rel
                        .commit_with(&mut session.store, &chunk, cold_phase && !flushed_edges)
                        .expect("commit edges");
                    drop(chunk);
                    if flush_budget(session, signals) {
                        flushed_edges = true;
                    }
                }
                total
            });
            if flips > 0 {
                self_dirty = true;
            }
        }
        if !self_dirty || !phase.fixpoint {
            return acc;
        }
        session.clear_memo();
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
        plan,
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
    if out.len() <= usize::from(has_root) + 1 {
        return vec![None];
    }
    out
}

pub fn run_phases(plan: &BoundPlan, range: Range<usize>, session: &mut Session, signals: &Signals) {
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
    for (batch_idx, batch) in batches.iter().enumerate() {
        if session.aborted() {
            break;
        }
        for phase_idx in range.start..end {
            if session.aborted() {
                break;
            }
            let phase = &plan.program.phases[phase_idx];
            let whole_exclusive = batched
                && phase.exclusive
                && !phase.local
                && !phase.walks.iter().any(|w| {
                    plan.program.phases[..phase_idx]
                        .iter()
                        .any(|prev| prev.local && prev.walks.contains(w))
                })
                && phase.walks.iter().all(|w| {
                    session
                        .items
                        .iter()
                        .filter(|e| e.alive && e.set == *w)
                        .count()
                        <= 32
                });
            if whole_exclusive && batch_idx > 0 {
                continue;
            }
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
            let acc = run_phase(
                plan,
                phase_idx,
                session,
                signals,
                if whole_exclusive {
                    None
                } else {
                    batch.as_ref()
                },
                base_phase_limit,
                phase_deadline,
            );
            if let Some(before) = caches_before {
                for (after, prev) in session.cache_snapshots().into_iter().zip(before) {
                    signals.send(Event::Cache {
                        phase: phase.name.clone(),
                        snap: after.delta(&prev),
                    });
                }
                for stats in session.store.table_stats() {
                    signals.send(Event::Table {
                        phase: phase.name.clone(),
                        stats,
                    });
                }
                signals.send(Event::Memory {
                    phase: phase.name.clone(),
                    snap: session.memory_snapshot_with(acc.peak_wave_bytes),
                });
            }
            let memos = session.store.hot().ephemeral_count();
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
