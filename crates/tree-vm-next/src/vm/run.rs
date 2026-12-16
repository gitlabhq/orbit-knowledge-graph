use std::ops::Range;
use std::time::Instant;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals, kind_bit, live};
use crate::program::{Pass, PassCase, Phase};
use crate::session::{DepKey, Session};
use crate::sink::{Event, Signals};
use crate::tree::{ColdData, NONE, Tree};
use crate::vm::cx::{BoundPlan, Cx, DepFrame, EvalStats, OutcomeCounts, Scratch};
use crate::vm::lookup::sync_stale_lookups;

pub const LOOKUP_STAT_SYM: Sym = Sym::inline("__lookup__");

struct WalkRegion {
    start: u32,
    scope: usize,
    outer_scope: Option<usize>,
}

struct ItemResult {
    item_id: u32,
    tree: Option<(Tree, Option<ColdData>)>,
    deps: FxHashMap<DepKey, u32>,
    scratch: Scratch,
    ms: u64,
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
    let end = range.end.min(plan.program.phases.len());
    for phase_idx in range.start..end {
        if session.aborted() {
            break;
        }
        run_phase(plan, phase_idx, session, signals);
        if !session.aborted() {
            session.completed_phase = phase_idx + 1;
        }
        if let Ok(flushed) = session.flush_if_over_budget() {
            for table in flushed {
                signals.send(Event::TableFlushed { table });
            }
        }
    }
    signals.send(Event::Halted {
        completed_phase: session.completed_phase,
        aborted: session.aborted(),
    });
}

fn run_one(plan: &BoundPlan, phase_idx: usize, session: &Session, item_id: u32) -> ItemResult {
    let started = Instant::now();
    let host_scope = session.items[item_id as usize].scope as usize;
    let phase = &plan.program.phases[phase_idx];
    let mut cx = Cx::new(plan, session, item_id, phase_idx as u16, host_scope, true);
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
                let grafted = cx.tree(item_id).mounts.clone();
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

    let deps = cx.take_deps(DepFrame::default());
    let tree = if cx.is_cut() {
        cx.s.wrote.clear();
        cx.s.out.clear();
        cx.s.tagged.clear();
        None
    } else {
        cx.local_tree.map(|mut modified_tree| {
            let allow_remap = cx.s.mutated && !session.rel.edge_trees.contains(&item_id);
            let cold = modified_tree.freeze(item_id, allow_remap);
            (modified_tree, cold)
        })
    };
    cx.s.l1 = Default::default();
    ItemResult {
        item_id,
        tree,
        deps,
        scratch: cx.s,
        ms: started.elapsed().as_millis() as u64,
    }
}

fn run_phase(plan: &BoundPlan, phase_idx: usize, session: &mut Session, signals: &Signals) {
    let phase = &plan.program.phases[phase_idx];
    let started = Instant::now();
    let item_count = session.items.len();
    let mut laps = 0usize;
    let mut total_items = 0usize;
    let mut counts = OutcomeCounts::default();
    let mut phase_evals = vec![EvalStats::default(); plan.func_count() + 1];
    session.memo.clear();
    session.memo.reset_gate(plan.func_count());
    let wave_size = session.store.budget().wave_size.max(256);
    let mut phase_wrote_tree = false;

    while !session.aborted() {
        let lap_started = Instant::now();
        laps += 1;
        sync_stale_lookups(plan, phase_idx, session);
        let stale: Vec<u32> = (0..item_count as u32)
            .into_par_iter()
            .filter(|&item_id| {
                let entry = &session.items[item_id as usize];
                entry.alive
                    && phase.walks.contains(&entry.set)
                    && session.item_is_stale(phase_idx as u16, item_id)
            })
            .collect();
        if stale.is_empty() {
            break;
        }
        total_items += stale.len();
        let mut deltas = Vec::new();
        let parallel = stale.len() >= 16;

        let mut chunks = stale.chunks(wave_size).peekable();
        while let Some(chunk) = chunks.next() {
            if session.aborted() {
                break;
            }
            let exec = |&item_id| run_one(plan, phase_idx, session, item_id);
            let results: Vec<ItemResult> = if parallel {
                chunk.par_iter().map(exec).collect()
            } else {
                chunk
                    .iter()
                    .take_while(|_| !session.aborted())
                    .map(exec)
                    .collect()
            };
            let rev_before = session.rel.rev;
            for mut result in results {
                let item_id = result.item_id;
                if let Some((tree, cold)) = result.tree {
                    phase_wrote_tree = true;
                    if result.scratch.mutated {
                        session.items[item_id as usize].version += 1;
                        let set = session.items[item_id as usize].set;
                        session.rel.bump(DepKey::Tree(item_id));
                        session.rel.bump(DepKey::Set(set));
                    }
                    session.store_frozen_tree(item_id, tree, cold);
                }
                if !result.scratch.cut_reason.is_empty() && result.scratch.cut_reason != "abort" {
                    signals.send(Event::ItemCut {
                        phase: phase.name.clone(),
                        item: session.items[item_id as usize].name.clone(),
                        reason: result.scratch.cut_reason,
                        ms: result.ms,
                    });
                }
                for &tag_key in &result.scratch.tagged {
                    session.rel.bump(DepKey::Tag(item_id, tag_key));
                }
                result.deps.retain(|key, _| match *key {
                    DepKey::Tree(tree_id) if tree_id == item_id => !phase.exclusive,
                    DepKey::Tag(tree_id, tag) if tree_id == item_id => {
                        !phase.exclusive && !result.scratch.tagged.contains(&tag)
                    }
                    _ => true,
                });
                for (dst, src) in counts.iter_mut().zip(result.scratch.counts) {
                    *dst += src;
                }
                for (dst, src) in phase_evals.iter_mut().zip(result.scratch.eval_stats) {
                    for (d, s) in dst.iter_mut().zip(src) {
                        d.0 += s.0;
                        d.1 += s.1;
                    }
                }
                session.set_item_out(phase_idx as u16, item_id, &result.scratch.out);
                deltas.extend(
                    session
                        .rel
                        .diff_item(
                            &mut session.store,
                            phase_idx as u16,
                            item_id,
                            &result.scratch.wrote,
                        )
                        .expect("diff edges"),
                );
                let deps: Vec<_> = result.deps.into_iter().collect();
                session.set_item_deps(phase_idx as u16, item_id, &deps);
            }
            if chunks.peek().is_some() && session.rel.rev != rev_before {
                session.memo.clear();
            }
            if let Ok(flushed) = session.flush_if_over_budget() {
                for table in flushed {
                    signals.send(Event::TableFlushed { table });
                }
            }
        }

        let flips = session
            .rel
            .commit(&mut session.store, &deltas)
            .expect("commit edges");
        signals.send(Event::Lap {
            phase: phase.name.clone(),
            lap: laps,
            stale: stale.len(),
            flips,
            ns: lap_started.elapsed().as_nanos() as u64,
        });
        if flips == 0 {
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

    if session.cfg.observe {
        let lookup_slot = plan.func_count();
        let mut by_sym: FxHashMap<Sym, EvalStats> = FxHashMap::default();
        for (func_idx, stats) in phase_evals.iter().enumerate() {
            let Some(sym) = (if func_idx == lookup_slot {
                Some(LOOKUP_STAT_SYM)
            } else {
                plan.program.funcs.get(func_idx).map(|f| f.name)
            }) else {
                continue;
            };
            let acc = by_sym.entry(sym).or_default();
            for (d, s) in acc.iter_mut().zip(*stats) {
                d.0 += s.0;
                d.1 += s.1;
            }
        }
        let rows: Vec<_> = by_sym
            .into_iter()
            .flat_map(|(sym, stats)| {
                stats
                    .into_iter()
                    .enumerate()
                    .filter(|&(_, (count, _))| count > 0)
                    .map(move |(outcome, (count, ns))| (sym, outcome as u8, count, ns))
            })
            .collect();
        if !rows.is_empty() {
            signals.send(Event::EvalSummary {
                phase: phase.name.clone(),
                rows,
            });
        }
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
    });
}

fn run_pass_group(cx: &mut Cx<'_>, group: &[PassCase], run: &[(u16, u16)], loc: Loc) -> Vals {
    let bp = cx.s.stack.len();
    for &(_, case_idx) in run {
        let case = &group[case_idx as usize];
        let pat = &cx.plan.program.pats[case.pat as usize];
        let locals = pat.locals as usize;
        cx.s.stack.truncate(bp);
        cx.s.stack.resize(bp + locals, Vals::new());
        if pat.root_slot != u16::MAX {
            cx.s.stack[bp + pat.root_slot as usize] = Val::Node(loc).one();
        }
        if cx.match_pat_in_frame(case.pat, Some(Val::Node(loc)), bp) {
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
    let (start, mut node_id) = {
        let tree = cx.tree(item_id);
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
        let first = tree.begin(start, !phase.bottom_up);
        (start, first)
    };
    let mut changed = false;
    if let Some(ref mut local_tree) = cx.local_tree {
        local_tree.born = vec![0; local_tree.nodes.len() / 64 + 1];
    }

    while node_id != NONE && !cx.is_cut() {
        let (kind, skip) = {
            let tree = cx.tree(item_id);
            let kind = tree.kind(node_id);
            let skip = tree.mounted(node_id)
                || (cx.local_tree.is_some()
                    && tree
                        .born
                        .get(node_id as usize / 64)
                        .is_none_or(|word| (word >> (node_id % 64)) & 1 == 1));
            (kind, skip)
        };
        let mut next_override = None;
        let candidates = if skip {
            &[][..]
        } else if (pass.kind_mask & kind_bit(kind)) != 0 {
            pass.by_kind
                .get(&kind)
                .map_or(pass.any_kind.as_slice(), Vec::as_slice)
        } else {
            pass.any_kind.as_slice()
        };
        for group_run in candidates.chunk_by(|a, b| a.0 == b.0) {
            let group = &pass.groups[group_run[0].0 as usize];
            let loc = Loc::new(item_id, node_id);
            cx.s.anchor = loc;
            let replacement: Vec<u32> = run_pass_group(cx, group, group_run, loc)
                .iter()
                .filter_map(|val| val.loc())
                .filter(|loc| loc.tree == item_id)
                .map(|loc| loc.node)
                .collect();
            if replacement.is_empty() || replacement == [node_id] {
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
        let tree = cx.tree(item_id);
        node_id = match next_override {
            Some(first_new) if phase.bottom_up => tree.step(first_new, start, false),
            Some(first_new) => first_new,
            None => tree.step(node_id, start, !phase.bottom_up),
        };
    }
    changed
}
