use std::cmp::Reverse;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Vals, kind_bit, live};
use crate::program::{Pass, PassCase, Phase};
use crate::session::{DepKey, Edge, Session};
use crate::sink::{Event, Signals};
use crate::tree::{ColdData, NONE, Tree};
use crate::vm::cx::{BoundPlan, Cx, DepFrame, EvalStats, OutcomeCounts, ProfAcc};
use crate::vm::lookup::sync_stale_lookups;

struct WalkRegion {
    start: u32,
    scope: usize,
    outer_scope: Option<usize>,
}

struct ItemResult {
    item_id: u32,
    tree: Option<Box<(Tree, Option<ColdData>)>>,
    deps: Vec<(DepKey, u32)>,
    wrote: Vec<Edge>,
    out: Vec<u8>,
    tagged: Vec<Sym>,
    counts: OutcomeCounts,
    mutated: bool,
    cut_reason: &'static str,
    ns: u64,
}

pub fn any_match(
    plan: &BoundPlan,
    session: &Session,
    item_id: u32,
    scope: usize,
    pat_id: u32,
) -> bool {
    let mut cx = Cx::new(plan, session, u32::MAX, 0, scope, false);
    let tree = cx.tree_arc(item_id);
    tree.order(tree.root)
        .into_iter()
        .any(|node_id| cx.match_pat_direct(pat_id, &[], Loc::new(item_id, node_id)))
}

pub fn run_pipeline(plan: &BoundPlan, session: &mut Session, signals: &Signals) {
    run_phases(plan, 0..plan.program.phases.len(), session, signals);
}

pub fn run_phases(plan: &BoundPlan, range: Range<usize>, session: &mut Session, signals: &Signals) {
    let profiling = signals.is_profiling();
    if profiling {
        session.set_profiling(true);
    }
    let end = range.end.min(plan.program.phases.len());
    for phase_idx in range.start..end {
        if session.aborted() {
            break;
        }
        run_phase(plan, phase_idx, session, signals);
        if !session.aborted() {
            session.completed_phase = phase_idx + 1;
        }
        if let Ok(ops) = session.flush_if_over_budget() {
            for op in ops {
                signals.send(Event::SstOp(op));
            }
        }
    }
    if profiling {
        session.set_profiling(false);
    }
    signals.send(Event::Halted {
        completed_phase: session.completed_phase,
        aborted: session.aborted(),
    });
}

fn run_one(
    plan: &BoundPlan,
    phase_idx: usize,
    session: &Session,
    item_id: u32,
    prof: Option<&mut ProfAcc>,
) -> ItemResult {
    let started = (session.cfg.budget_ms > 0 || prof.is_some()).then(Instant::now);
    let host_scope = session.items[item_id as usize].scope as usize;
    let phase = &plan.program.phases[phase_idx];
    let mut cx =
        Cx::new(plan, session, item_id, phase_idx as u16, host_scope, true).with_prof(prof);
    cx.read_key(DepKey::Source(item_id));
    if cx.session.aborted() {
        cx.s.cut_reason = "abort";
    } else {
        let mut regions = vec![WalkRegion {
            start: NONE,
            scope: host_scope,
            outer_scope: None,
        }];
        let mut executed = FxHashSet::default();
        let mut region_idx = 0;
        while let Some(region) = regions.get(region_idx) {
            let start = region.start;
            let scope = region.scope;
            let outer_scope = region.outer_scope;
            let at = Loc::new(item_id, start);
            for (pass_scope, is_mounted) in outer_scope
                .map(|outer| (outer, true))
                .into_iter()
                .chain([(scope, false)])
            {
                for pass in plan.program.passes[pass_scope][phase_idx]
                    .iter()
                    .filter(|pass| {
                        pass.mounted == is_mounted && executed.insert((start, &pass.name))
                    })
                {
                    cx.scope = pass_scope;
                    while !cx.is_cut() && run_pass(&mut cx, at, pass, phase) && pass.repeat {}
                }
            }
            if region_idx == 0 {
                let grafted = cx.cur_tree_ref().mounts.clone();
                for (mount_node, mount_scope) in grafted {
                    regions.push(WalkRegion {
                        start: mount_node,
                        scope: mount_scope as usize,
                        outer_scope: Some(host_scope),
                    });
                }
            }
            region_idx += 1;
        }
    }

    let mut deps = cx.take_deps(DepFrame::default());
    let (tree, wrote, out, tagged) = if cx.is_cut() {
        cx.s.tagged.clear();
        (None, Vec::new(), Vec::new(), Vec::new())
    } else {
        let tree = cx.t.take_local().map(|mut modified_tree| {
            let allow_remap = cx.s.mutated && !session.rel.edge_trees.contains(&item_id);
            let cold = modified_tree.freeze(item_id, allow_remap);
            Box::new((modified_tree, cold))
        });
        let wrote = std::mem::take(&mut cx.s.wrote);
        let out = std::mem::take(&mut cx.s.out);
        let tagged = if cx.s.tagged.is_empty() {
            Vec::new()
        } else {
            cx.s.tagged.iter().copied().collect()
        };
        (tree, wrote, out, tagged)
    };
    deps.retain(|key, _| match *key {
        DepKey::Tree(tree_id) if tree_id == item_id => !phase.exclusive,
        DepKey::Tag(tree_id, tag) if tree_id == item_id => {
            !phase.exclusive && !cx.s.tagged.contains(&tag)
        }
        _ => true,
    });
    let deps: Vec<_> = deps.into_iter().collect();
    let ns = started.map_or(0, |t| t.elapsed().as_nanos() as u64);
    if let Some(p) = cx.prof.as_deref_mut() {
        p.push_slow(item_id, ns);
    }
    ItemResult {
        item_id,
        tree,
        deps,
        wrote,
        out,
        tagged,
        counts: cx.s.counts,
        mutated: cx.s.mutated,
        cut_reason: cx.s.cut_reason,
        ns,
    }
}

fn run_phase(plan: &BoundPlan, phase_idx: usize, session: &mut Session, signals: &Signals) {
    let phase = &plan.program.phases[phase_idx];
    let profiling = signals.is_profiling();
    let started = Instant::now();
    let caches_before = profiling.then(|| session.cache_snapshots());
    let item_count = session.items.len();
    let (mut laps, mut total_items) = (0usize, 0usize);
    let (mut eval_ns, mut apply_ns, mut flush_ns, mut commit_ns) = (0u64, 0u64, 0u64, 0u64);
    let mut counts = OutcomeCounts::default();
    let dt = |t: Option<Instant>| t.map_or(0, |t| t.elapsed().as_nanos() as u64);
    let func_slots = plan.func_count() + 1;
    let native_slots = plan.natives.len();
    let mut phase_prof = profiling.then(|| ProfAcc::new(func_slots, native_slots, 0));
    let seed_ctr = AtomicU64::new(0);
    session.memo.clear();
    session.memo.reset_gate(plan.func_count());
    let wave_size = session.store.budget().wave_size.max(256);
    let mut phase_wrote_tree = false;
    let has_candidates = session
        .items
        .iter()
        .any(|entry| entry.alive && phase.walks.contains(&entry.set));

    while has_candidates && !session.aborted() {
        let lap_started = Instant::now();
        laps += 1;
        let cold_phase = (phase_idx as u16) >= session.phase_limit;
        if !cold_phase {
            sync_stale_lookups(plan, phase_idx, session);
        }
        let mut stale: Vec<u32> = (0..item_count as u32)
            .into_par_iter()
            .filter(|&item_id| {
                let entry = &session.items[item_id as usize];
                entry.alive
                    && phase.walks.contains(&entry.set)
                    && (cold_phase || session.item_is_stale(phase_idx as u16, item_id))
            })
            .collect();
        if stale.is_empty() {
            break;
        }
        stale.sort_unstable_by_key(|&id| (Reverse(session.items[id as usize].nodes), id));
        total_items += stale.len();
        let mut deltas = Vec::new();
        let (mut read_edges, mut lap_non_edge) = (0u64, false);
        let parallel = stale.len() >= 16;

        let chunk_size = if phase.exclusive {
            wave_size
        } else {
            wave_size * 4
        };
        let mut chunks = stale.chunks(chunk_size).peekable();
        while let Some(chunk) = chunks.next() {
            if session.aborted() {
                break;
            }
            let t_eval = profiling.then(Instant::now);
            let results: Vec<ItemResult> = match (parallel, phase_prof.as_mut()) {
                (true, Some(acc)) => {
                    let (res, wp) = chunk
                        .par_iter()
                        .fold(
                            || (Vec::new(), None::<ProfAcc>),
                            |(mut out, mut p), &id| {
                                let slot = p.get_or_insert_with(|| {
                                    ProfAcc::new(
                                        func_slots,
                                        native_slots,
                                        seed_ctr.fetch_add(17, Ordering::Relaxed),
                                    )
                                });
                                out.push(run_one(plan, phase_idx, session, id, Some(slot)));
                                (out, p)
                            },
                        )
                        .reduce(
                            || (Vec::new(), None),
                            |(mut ao, ap), (bo, bp)| {
                                ao.extend(bo);
                                (
                                    ao,
                                    match (ap, bp) {
                                        (Some(mut a), Some(b)) => {
                                            a.merge(b);
                                            Some(a)
                                        }
                                        (a, b) => a.or(b),
                                    },
                                )
                            },
                        );
                    if let Some(wp) = wp {
                        acc.merge(wp);
                    }
                    res
                }
                (true, None) => chunk
                    .par_iter()
                    .map(|&id| run_one(plan, phase_idx, session, id, None))
                    .collect(),
                (false, mut prof) => chunk
                    .iter()
                    .take_while(|_| !session.aborted())
                    .map(|&id| run_one(plan, phase_idx, session, id, prof.as_deref_mut()))
                    .collect(),
            };
            eval_ns += dt(t_eval);
            let t_apply = profiling.then(Instant::now);
            let rev_before = session.rel.rev;
            for result in results {
                let item_id = result.item_id;
                if let Some(boxed) = result.tree {
                    let (tree, cold) = *boxed;
                    phase_wrote_tree = true;
                    if result.mutated {
                        lap_non_edge = true;
                        session.items[item_id as usize].version += 1;
                        let set = session.items[item_id as usize].set;
                        session.rel.bump(DepKey::Tree(item_id));
                        session.rel.bump(DepKey::Set(set));
                    }
                    session.store_frozen_tree(item_id, tree, cold);
                }
                if !result.cut_reason.is_empty() && result.cut_reason != "abort" {
                    signals.send(Event::ItemCut {
                        phase: phase.name.clone(),
                        item: session.items[item_id as usize].name.clone(),
                        reason: result.cut_reason,
                        ms: result.ns / 1_000_000,
                    });
                }
                for &tag_key in &result.tagged {
                    lap_non_edge = true;
                    session.rel.bump(DepKey::Tag(item_id, tag_key));
                }
                if cold_phase {
                    for &(dep, _) in &result.deps {
                        match dep {
                            DepKey::Edge(s, _) if s.kind < 64 => read_edges |= 1u64 << s.kind,
                            DepKey::Edge(..) => lap_non_edge = true,
                            _ => {}
                        }
                    }
                }
                for (dst, src) in counts.iter_mut().zip(result.counts) {
                    *dst += src;
                }
                session.set_item_out(phase_idx as u16, item_id, &result.out);
                deltas.extend(
                    session
                        .rel
                        .diff_item(&mut session.store, phase_idx as u16, item_id, &result.wrote)
                        .expect("diff edges"),
                );
                session.set_item_deps(phase_idx as u16, item_id, &result.deps);
            }
            if chunks.peek().is_some() && session.rel.rev != rev_before {
                session.memo.clear();
            }
            apply_ns += dt(t_apply);
            let t_flush = profiling.then(Instant::now);
            if let Ok(ops) = session.flush_if_over_budget() {
                for op in ops {
                    signals.send(Event::SstOp(op));
                }
            }
            flush_ns += dt(t_flush);
        }

        let t_commit = profiling.then(Instant::now);
        let flips = session
            .rel
            .commit(&mut session.store, &deltas)
            .expect("commit edges");
        commit_ns += dt(t_commit);
        signals.send(Event::Lap {
            phase: phase.name.clone(),
            lap: laps,
            stale: stale.len(),
            flips,
            ns: lap_started.elapsed().as_nanos() as u64,
        });
        let written = deltas.iter().try_fold(0u64, |m, (e, _)| {
            (e.kind < 64).then_some(m | (1u64 << e.kind))
        });
        let no_conflict = cold_phase
            && !lap_non_edge
            && written.is_some_and(|w| (read_edges & w) == 0)
            && !session
                .rel
                .lookup_tables
                .read()
                .expect("lookup_tables")
                .values()
                .any(|s| s.read().expect("lookup_table").has_extra);
        if flips == 0 || no_conflict {
            break;
        }
        if phase_wrote_tree {
            session.ephemeral.clear();
            phase_wrote_tree = false;
        }
        session.memo.clear();
    }
    if phase_wrote_tree {
        session.ephemeral.clear();
    }

    if let Some(prof) = phase_prof {
        let mut by_name: FxHashMap<String, EvalStats> = FxHashMap::default();
        for (i, stats) in prof.eval_stats.iter().enumerate() {
            if stats.iter().all(|&(c, _)| c == 0) {
                continue;
            }
            let name = plan.program.funcs.get(i).map_or_else(
                || "<lookup>".to_owned(),
                |f| session.resolve(f.name).as_str().to_owned(),
            );
            for (d, s) in by_name.entry(name).or_default().iter_mut().zip(*stats) {
                d.0 += s.0;
                d.1 += s.1;
            }
        }
        let rows: Vec<_> = by_name
            .into_iter()
            .flat_map(|(name, stats)| {
                stats
                    .into_iter()
                    .enumerate()
                    .filter(|&(_, (c, _))| c > 0)
                    .map(move |(o, (c, ns))| (name.clone(), o as u8, c, ns))
            })
            .collect();
        if !rows.is_empty() {
            signals.send(Event::EvalSummary {
                phase: phase.name.clone(),
                rows,
            });
        }
        let natives = prof
            .native_stats
            .into_iter()
            .enumerate()
            .filter(|&(_, (c, _))| c > 0)
            .map(|(i, (c, ns))| {
                let s = session.resolve(plan.program.native_names[i]);
                (s.as_str().to_owned(), c, ns)
            })
            .collect();
        let mut caches: Vec<_> = session
            .cache_snapshots()
            .into_iter()
            .zip(caches_before.expect("caches"))
            .map(|(after, before)| after.delta(&before))
            .collect();
        if let Some(memo_snap) = caches.iter_mut().find(|c| c.name == "memo") {
            memo_snap.gated = counts[3];
        }
        let slow_items = prof
            .slow
            .into_iter()
            .map(|(id, ns)| (session.items[id as usize].name.clone(), ns))
            .collect();
        signals.send(Event::PhaseProfile {
            phase: phase.name.clone(),
            natives,
            caches,
            slow_items,
        });
    }

    let phase_memos = session.memo.count();
    session.memo.clear();

    signals.send(Event::PhaseEnd {
        phase: phase.name.clone(),
        mode: if phase.exclusive {
            "exclusive"
        } else {
            "shared"
        },
        items: total_items,
        laps,
        edges: session.rel.live_edges,
        memos: phase_memos,
        hits: counts[0],
        misses: counts[1],
        cycles: counts[2],
        ns: started.elapsed().as_nanos() as u64,
        eval_ns,
        apply_ns,
        flush_ns,
        commit_ns,
    });
}

fn run_pass_group(cx: &mut Cx<'_>, group: &[PassCase], run: &[(u16, u16)], loc: Loc) -> Vals {
    let bp = cx.s.stack.len();
    for &(_, case_idx) in run {
        let case = &group[case_idx as usize];
        let locals = cx.plan.program.pats[case.pat as usize].locals as usize;
        cx.s.stack.truncate(bp);
        if cx
            .match_pat_slots(case.pat, bp, 0, loc, Some(loc), true)
            .is_some()
        {
            let vals = cx.run_in_place(case.body, bp, locals);
            if !vals.is_empty() {
                return live(vals);
            }
        }
    }
    cx.s.stack.truncate(bp);
    Vals::new()
}

fn run_pass(cx: &mut Cx<'_>, at: Loc, pass: &Pass, phase: &Phase) -> bool {
    let item_id = at.tree;
    let top_down = !phase.bottom_up;
    let (start, mut node_id, born_cutoff) = {
        let tree = cx.cur_tree_ref();
        if pass.any_kind.is_empty()
            && ((tree.kind_mask & pass.kind_mask) == 0
                || !tree
                    .vocab
                    .iter()
                    .any(|kind| pass.by_kind.contains_key(kind)))
        {
            return false;
        }
        let start = if at.node == NONE { tree.root } else { at.node };
        let first = tree.begin(start, top_down);
        (start, first, tree.nodes.len() as u32)
    };
    let mut changed = false;

    while node_id != NONE && !cx.is_cut() {
        let tree = cx.cur_tree_ref();
        let kind = tree.kind(node_id);
        let skip = node_id >= born_cutoff || tree.mounted(node_id);
        let candidates = if skip {
            &[][..]
        } else if (pass.kind_mask & kind_bit(kind)) != 0 {
            pass.by_kind
                .get(&kind)
                .map_or(pass.any_kind.as_slice(), Vec::as_slice)
        } else {
            pass.any_kind.as_slice()
        };
        if candidates.is_empty() {
            node_id = tree.step(node_id, start, top_down);
            continue;
        }
        let mut next_override = None;
        for group_run in candidates.chunk_by(|a, b| a.0 == b.0) {
            let group = &pass.groups[group_run[0].0 as usize];
            let loc = Loc::new(item_id, node_id);
            cx.s.anchor = loc;
            let vals = run_pass_group(cx, group, group_run, loc);
            if vals.is_empty() {
                continue;
            }
            let replacement: SmallVec<[u32; 4]> = vals
                .iter()
                .filter_map(|val| val.loc())
                .filter(|loc| loc.tree == item_id)
                .map(|loc| loc.node)
                .collect();
            if replacement.is_empty() || replacement.as_slice() == [node_id] {
                continue;
            }
            cx.apply_staged();
            cx.mark_mutated();
            cx.local_tree_mut(item_id).replace(node_id, &replacement);
            next_override = Some(replacement[0]);
            changed = true;
            break;
        }
        cx.apply_staged();
        let tree = cx.cur_tree_ref();
        node_id = match next_override {
            Some(first_new) if phase.bottom_up => tree.step(first_new, start, false),
            Some(first_new) => first_new,
            None => tree.step(node_id, start, top_down),
        };
    }
    changed
}
