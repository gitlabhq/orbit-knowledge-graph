use std::cmp::Reverse;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Vals, kind_bit, live};
use crate::program::{Pass, PassCase};
use crate::session::rel::{PreparedEdges, prepare_edges};
use crate::session::{DepKey, Session};
use crate::sink::{Event, Signals};
use crate::sst::to_bytes;
use crate::tree::{ColdData, NONE, Tree};
use crate::vm::cx::{BoundPlan, Cx, DepFrame, EvalStats, OutcomeCounts, ProfAcc};
use crate::vm::lookup::sync_stale_lookups;

struct ProfGuard<'a>(Option<(ProfAcc, &'a Mutex<ProfAcc>)>);

impl Drop for ProfGuard<'_> {
    fn drop(&mut self) {
        if let Some((acc, dst)) = self.0.take() {
            dst.lock().expect("prof").merge(acc);
        }
    }
}

fn group_nodes(session: &Session, ids: impl IntoIterator<Item = u32>) -> FxHashMap<u32, u64> {
    let mut out: FxHashMap<u32, u64> = FxHashMap::default();
    for id in ids {
        let e = &session.items[id as usize];
        *out.entry(session.scope_group(e.scope)).or_insert(0) += u64::from(e.nodes);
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

struct ItemResult {
    item_id: u32,
    tree: Option<Box<(Tree, Option<ColdData>)>>,
    d_bytes: Vec<u8>,
    read_edges: Option<u64>,
    edges: PreparedEdges,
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
    let mut cx = Cx::new(plan, session, u32::MAX, 0, scope, false, None, None);
    let tree = cx.tree_arc(item_id);
    tree.order(tree.root)
        .into_iter()
        .any(|node_id| cx.match_pat_raw(pat_id, 0, 0, Loc::new(item_id, node_id)))
}

pub fn run_pipeline(plan: &BoundPlan, session: &mut Session, signals: &Signals) {
    run_phases(plan, 0..plan.program.phases.len(), session, signals);
}

pub fn run_phases(plan: &BoundPlan, range: Range<usize>, session: &mut Session, signals: &Signals) {
    if session.scope_groups.is_empty() && !plan.program.scope_sees.is_empty() {
        session.set_scope_groups(&plan.program);
    }
    let profiling = signals.is_profiling();
    if profiling {
        session.set_profiling(true);
    }
    let end = range.end.min(plan.program.phases.len());
    let base_phase_limit = session.phase_limit;
    let mut groups_map = if end.saturating_sub(range.start) > 1 {
        group_nodes(
            session,
            session
                .items
                .iter()
                .enumerate()
                .filter_map(|(i, e)| e.alive.then_some(i as u32)),
        )
    } else {
        FxHashMap::default()
    };
    let has_root = groups_map.remove(&0).is_some();
    let batches: Vec<Option<FxHashSet<u32>>> = if groups_map.len() > 1 {
        let mut out = Vec::new();
        if has_root {
            out.push(Some(FxHashSet::from_iter([0u32])));
        }
        let mut groups: Vec<(u32, u64)> = groups_map.into_iter().collect();
        let all_scopes = plan.program.scope_sees.len();
        groups.sort_unstable_by_key(|&(g, nodes)| {
            let wide = plan
                .program
                .scope_sees
                .get(g as usize)
                .is_some_and(|s| s.len() == all_scopes);
            (wide, nodes, g)
        });
        let budget_nodes = (session.store.budget().share(40) / 64).max(1) as u64;
        let (mut cur, mut cur_nodes) = (FxHashSet::default(), 0u64);
        for (g, nodes) in groups {
            if !cur.is_empty() && cur_nodes.saturating_add(nodes) > budget_nodes {
                out.push(Some(std::mem::take(&mut cur)));
                cur_nodes = 0;
            }
            cur.insert(g);
            cur_nodes = cur_nodes.saturating_add(nodes);
        }
        if !cur.is_empty() {
            out.push(Some(cur));
        }
        out
    } else {
        vec![None]
    };
    let batched = batches.len() > 1;
    let mut scope_deadlines: FxHashMap<String, Instant> = FxHashMap::default();
    let mut scope_timed_out: FxHashSet<String> = FxHashSet::default();
    for batch in &batches {
        if session.aborted() {
            break;
        }
        for phase_idx in range.start..end {
            if session.aborted() {
                break;
            }
            let scope_key = &plan.program.phases[phase_idx].scope_budget;
            let phase_deadline = if scope_key.is_empty() {
                None
            } else if let Some(&ms) = session.cfg.budgets.get(scope_key) {
                (ms > 0).then(|| {
                    *scope_deadlines
                        .entry(scope_key.clone())
                        .or_insert_with(|| Instant::now() + Duration::from_millis(ms))
                })
            } else {
                None
            };
            let timed_out = run_phase(
                plan,
                phase_idx,
                session,
                signals,
                batch.as_ref(),
                base_phase_limit,
                phase_deadline,
            );
            if timed_out && !scope_key.is_empty() && scope_timed_out.insert(scope_key.clone()) {
                signals.send(Event::ItemCut {
                    phase: plan.program.phases[phase_idx].name.clone(),
                    item: String::new(),
                    reason: "phase_timeout",
                    ms: session.cfg.budgets.get(scope_key).copied().unwrap_or(0),
                });
            }
            if !batched && !session.aborted() {
                session.phase_limit = session.phase_limit.max((phase_idx + 1) as u16);
                session.completed_phase = phase_idx + 1;
            }
            flush_budget(session, signals);
        }
        if batched {
            session.clear_batch_caches();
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

pub fn run_local_tree(
    plan: &BoundPlan,
    session: &Session,
    item_id: u32,
    scope: u32,
    tree: Tree,
) -> (Tree, Option<ColdData>, Option<Vec<u8>>) {
    let result = run_one_with(
        plan,
        0,
        session,
        item_id,
        Some((scope as usize, tree)),
        None,
        None,
    );
    let (tree, cold) = *result.tree.expect("local tree");
    let d_bytes = result.cut_reason.is_empty().then_some(result.d_bytes);
    (tree, cold, d_bytes)
}

fn run_one_with(
    plan: &BoundPlan,
    phase_idx: usize,
    session: &Session,
    item_id: u32,
    initial: Option<(usize, Tree)>,
    phase_deadline: Option<Instant>,
    prof: Option<&mut ProfAcc>,
) -> ItemResult {
    let phase = &plan.program.phases[phase_idx];
    let started = (session.cfg.budget_ms > 0
        || !phase.tree_budget.is_empty()
        || phase_deadline.is_some()
        || prof.is_some())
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
    let mut cx = Cx::new(
        plan,
        session,
        item_id,
        phase_idx as u16,
        host_scope,
        true,
        initial_tree,
        prof,
    );
    cx.phase_deadline = phase_deadline;
    cx.read_key(DepKey::Source(item_id));
    if cx.session.aborted() {
        cx.s.cut_reason = "abort";
    } else if phase_deadline.is_some_and(|d| Instant::now() >= d) {
        cx.s.cut_reason = "phase_timeout";
    } else {
        for stage in 0..=phase.max_stage {
            if cx.is_cut() {
                break;
            }
            let mut regions = vec![(NONE, host_scope, None)];
            let mut executed = FxHashSet::default();
            let mut region_idx = 0;
            while let Some(&(start, scope, outer_scope)) = regions.get(region_idx) {
                let at = Loc::new(item_id, start);
                for (pass_scope, is_mounted) in outer_scope
                    .map(|outer| (outer, true))
                    .into_iter()
                    .chain([(scope, false)])
                {
                    for pass in plan.program.passes[pass_scope][phase_idx]
                        .iter()
                        .filter(|pass| {
                            pass.stage == stage
                                && pass.mounted == is_mounted
                                && executed.insert((start, &pass.name))
                        })
                    {
                        cx.scope = pass_scope;
                        while !cx.is_cut() && run_pass(&mut cx, at, pass) && pass.repeat {}
                    }
                }
                if region_idx == 0 {
                    for (mount_node, mount_scope) in cx.t.cur_tree_ref().mounts.clone() {
                        regions.push((mount_node, mount_scope as usize, Some(host_scope)));
                    }
                }
                region_idx += 1;
            }
        }
    }

    let deps = cx.take_deps(DepFrame::default());
    let cut = cx.is_cut();
    if cut {
        cx.s.tagged.clear();
    }
    let tree = (!cut || is_initial)
        .then(|| cx.t.take_local())
        .flatten()
        .map(|mut t| {
            let cold = t.freeze(item_id, is_initial);
            Box::new((t, cold))
        });
    let (wrote, out, tagged) = if cut {
        let kept = if cx.s.cut_reason == "abort" {
            Vec::new()
        } else {
            std::mem::take(&mut cx.s.wrote)
        };
        (kept, Vec::new(), Vec::new())
    } else {
        (
            std::mem::take(&mut cx.s.wrote),
            std::mem::take(&mut cx.s.out),
            cx.s.tagged.iter().copied().collect(),
        )
    };
    let edges = prepare_edges(phase_idx as u16, item_id, wrote);
    let mut read_edges = Some(0u64);
    let mut deps: Vec<_> = deps
        .into_iter()
        .filter(|&(key, _)| match key {
            DepKey::Tree(t) if t == item_id => !phase.exclusive,
            DepKey::Tag(t, tag) if t == item_id => !phase.exclusive && !cx.s.tagged.contains(&tag),
            DepKey::Edge(_, kind, _, _, _) => {
                read_edges = read_edges.filter(|_| kind < 64).map(|m| m | (1u64 << kind));
                true
            }
            _ => true,
        })
        .collect();
    deps.sort_unstable_by_key(|&(k, _)| k);
    let d_bytes = lz4_flex::compress_prepend_size(&to_bytes(&deps));
    let ns = started.map_or(0, |t| t.elapsed().as_nanos() as u64);
    if let Some(p) = cx.prof.as_deref_mut() {
        p.push_slow(item_id, ns);
    }
    ItemResult {
        item_id,
        tree,
        d_bytes,
        read_edges,
        edges,
        out,
        tagged,
        counts: cx.s.counts,
        mutated: cx.s.mutated,
        cut_reason: cx.s.cut_reason,
        ns,
    }
}

fn run_phase(
    plan: &BoundPlan,
    phase_idx: usize,
    session: &mut Session,
    signals: &Signals,
    group_filter: Option<&FxHashSet<u32>>,
    base_phase_limit: u16,
    phase_deadline: Option<Instant>,
) -> bool {
    let phase = &plan.program.phases[phase_idx];
    let profiling = signals.is_profiling();
    let started = Instant::now();
    let caches_before = profiling.then(|| session.cache_snapshots());
    let (mut laps, mut total_items) = (0usize, 0usize);
    let (mut eval_ns, mut apply_ns, mut flush_ns, mut commit_ns) = (0u64, 0u64, 0u64, 0u64);
    let mut counts = OutcomeCounts::default();
    let dt = |t: Option<Instant>| t.map_or(0, |t| t.elapsed().as_nanos() as u64);
    let func_slots = plan.func_count() + 1;
    let native_slots = plan.natives.len();
    let phase_prof = profiling.then(|| Mutex::new(ProfAcc::new(func_slots, native_slots, 0)));
    let seed_ctr = AtomicU64::new(0);
    session.memo.clear();
    session.memo.reset_gate(plan.func_count());
    let wave_size = session.store.budget().wave_size.max(256);
    let mut phase_wrote_tree = false;
    let skip_local = phase_idx == 0 && phase.local;
    let candidates: Vec<u32> = session
        .items
        .iter()
        .enumerate()
        .filter_map(|(i, e)| {
            (e.alive
                && phase.walks.contains(&e.set)
                && group_filter.is_none_or(|gs| gs.contains(&session.scope_group(e.scope)))
                && !(skip_local && e.local_done))
                .then_some(i as u32)
        })
        .collect();

    let mut phase_timed_out = false;

    while !candidates.is_empty() && !session.aborted() && !phase_timed_out {
        let lap_started = Instant::now();
        laps += 1;
        let cold_phase = laps == 1 && (phase_idx as u16) >= base_phase_limit;
        let mut stale: Vec<u32> = if cold_phase {
            candidates.clone()
        } else {
            sync_stale_lookups(plan, phase_idx, session);
            candidates
                .par_iter()
                .copied()
                .filter(|&id| session.item_is_stale(phase_idx as u16, id))
                .collect()
        };
        if stale.is_empty() {
            break;
        }
        let gn = group_nodes(session, stale.iter().copied());
        stale.sort_unstable_by_key(|&id| {
            let e = &session.items[id as usize];
            let g = session.scope_group(e.scope);
            (Reverse(gn[&g]), g, Reverse(e.nodes), id)
        });
        total_items += stale.len();
        let mut deltas = Vec::new();
        let (mut read_edges, mut lap_non_edge) = (Some(0u64), false);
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
            if phase_deadline.is_some_and(|d| Instant::now() >= d) {
                phase_timed_out = true;
                break;
            }
            let t_eval = profiling.then(Instant::now);
            let results: Vec<ItemResult> = if parallel {
                chunk
                    .par_iter()
                    .map_init(
                        || {
                            ProfGuard(phase_prof.as_ref().map(|dst| {
                                let seed = seed_ctr.fetch_add(17, Ordering::Relaxed);
                                (ProfAcc::new(func_slots, native_slots, seed), dst)
                            }))
                        },
                        |guard, &id| {
                            let prof = guard.0.as_mut().map(|(a, _)| a);
                            run_one_with(plan, phase_idx, session, id, None, phase_deadline, prof)
                        },
                    )
                    .collect()
            } else {
                let mut guard = phase_prof.as_ref().map(|m| m.lock().expect("prof"));
                chunk
                    .iter()
                    .take_while(|_| {
                        !session.aborted() && !phase_deadline.is_some_and(|d| Instant::now() >= d)
                    })
                    .map(|&id| {
                        run_one_with(
                            plan,
                            phase_idx,
                            session,
                            id,
                            None,
                            phase_deadline,
                            guard.as_deref_mut(),
                        )
                    })
                    .collect()
            };
            if phase_deadline.is_some_and(|d| Instant::now() >= d) {
                phase_timed_out = true;
            }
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
                        let entry = &session.items[item_id as usize];
                        let (set, scope) = (entry.set, entry.scope);
                        session.rel.widen_edge_kinds(item_id);
                        session.rel.bump(DepKey::Tree(item_id));
                        session.bump_set(set, scope);
                    }
                    session.store_frozen_tree(item_id, tree, cold, None);
                }
                if result.cut_reason == "phase_timeout" {
                    phase_timed_out = true;
                } else if !result.cut_reason.is_empty() && result.cut_reason != "abort" {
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
                    read_edges = read_edges.zip(result.read_edges).map(|(a, b)| a | b);
                }
                for (dst, src) in counts.iter_mut().zip(result.counts) {
                    *dst += src;
                }
                let payload = (result.d_bytes, result.out, result.edges);
                session.write_item(phase_idx as u16, item_id, cold_phase, payload, &mut deltas);
            }
            if chunks.peek().is_some() && session.rel.rev != rev_before {
                session.memo.clear();
            }
            apply_ns += dt(t_apply);
            let t_flush = profiling.then(Instant::now);
            flush_budget(session, signals);
            flush_ns += dt(t_flush);
        }

        let t_commit = profiling.then(Instant::now);
        let flips = session
            .rel
            .commit_with(&mut session.store, &deltas, cold_phase)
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
            && read_edges.zip(written).is_some_and(|(r, w)| (r & w) == 0)
            && !session
                .rel
                .lookup_tables
                .read()
                .expect("lookup_tables")
                .values()
                .any(|s| s.read().expect("lookup_table").has_extra);
        if phase_wrote_tree {
            session.ephemeral.clear();
            phase_wrote_tree = false;
        }
        if flips == 0 || no_conflict {
            break;
        }
        session.memo.clear();
    }

    if let Some(prof) = phase_prof.map(|m| m.into_inner().expect("prof")) {
        let mut by_sym: FxHashMap<Option<Sym>, EvalStats> = FxHashMap::default();
        for (i, stats) in prof.eval_stats.iter().enumerate() {
            if stats.iter().all(|&(c, _)| c == 0) {
                continue;
            }
            let key = plan.program.funcs.get(i).map(|f| f.name);
            for (d, s) in by_sym.entry(key).or_default().iter_mut().zip(*stats) {
                d.0 += s.0;
                d.1 += s.1;
            }
        }
        let rows: Vec<_> = by_sym
            .into_iter()
            .flat_map(|(key, stats)| {
                let name = key.map_or_else(
                    || "<lookup>".to_owned(),
                    |sym| session.resolve(sym).as_str().to_owned(),
                );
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
        let func_count = plan.program.funcs.len();
        let mut by_stack: FxHashMap<String, (u64, u64)> = FxHashMap::default();
        for (slots, (calls, ns)) in prof.call_stacks {
            let mut key = String::new();
            for &slot in &slots {
                let s = slot as usize;
                let (prefix, label) = if let Some(f) = plan.program.funcs.get(s) {
                    ("", session.resolve(f.name))
                } else if s == func_count {
                    ("", session.resolve(Sym::inline("<lookup>")))
                } else if let Some(&sym) = plan.program.native_names.get(s - func_count - 1) {
                    ("native:", session.resolve(sym))
                } else {
                    continue;
                };
                if label.is_empty() {
                    continue;
                }
                if !key.is_empty() {
                    key.push(';');
                }
                key.push_str(prefix);
                key.push_str(label.as_str());
            }
            if !key.is_empty() {
                let e = by_stack.entry(key).or_default();
                e.0 += calls;
                e.1 += ns;
            }
        }
        let mut call_stacks: Vec<_> = by_stack
            .into_iter()
            .map(|(stack, (calls, ns))| (stack, calls, ns))
            .collect();
        call_stacks.sort_unstable_by(|a, b| b.2.cmp(&a.2).then_with(|| b.1.cmp(&a.1)));
        signals.send(Event::PhaseProfile {
            phase: phase.name.clone(),
            natives,
            caches,
            slow_items,
            call_stacks,
        });
    }

    let phase_memos = session.memo.count();
    session.memo.clear();
    let lookups = session.rel.lookup_tables.get_mut().expect("lookup_tables");
    let before = lookups.len();
    lookups.retain(|_, slot| {
        slot.read()
            .expect("lookup_table")
            .last_used_phase
            .load(Ordering::Relaxed)
            >= phase_idx as u16
    });
    if lookups.len() < before {
        session.unbacked_lookups = true;
    }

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
    phase_timed_out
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

fn run_pass(cx: &mut Cx<'_>, at: Loc, pass: &Pass) -> bool {
    let item_id = at.tree;
    let top_down = !pass.bottom_up;
    let (start, mut node_id, born_cutoff) = {
        let tree = cx.t.cur_tree_ref();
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
        (start, tree.begin(start, top_down), tree.nodes.len() as u32)
    };
    let mut changed = false;

    while node_id != NONE && !cx.is_cut() {
        let tree = cx.t.cur_tree_ref();
        let kind = tree.kind(node_id);
        let candidates = if node_id >= born_cutoff || tree.mounted(node_id) {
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
        let tree = cx.t.cur_tree_ref();
        node_id = match next_override {
            Some(first_new) if pass.bottom_up => tree.step(first_new, start, false),
            Some(first_new) => first_new,
            None => tree.step(node_id, start, top_down),
        };
    }
    changed
}
