use std::time::Instant;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::eval::{Cx, Function, MountFn, Scratch};
use crate::index::sync_stale_indexes;
use crate::ir::{Env, Event, EventSink, OutputSink, Pass, Phase};
use crate::load::Plan;
use crate::store::{DepKey, State};
use crate::tree::{NONE, Tree};
use crate::val::{Loc, Val, intern, kind_bit};

struct ItemResult {
    f: u32,
    tree: Option<Tree>,
    deps: FxHashMap<DepKey, u32>,
    s: Scratch,
    ms: u64,
}

pub fn run_pipeline(
    plan: &Plan,
    state: &mut State,
    mount: &MountFn<'_>,
    out_sink: &dyn OutputSink,
    events: &dyn EventSink,
) {
    for (&base, conds) in &plan.variants {
        let files: Vec<u32> = (0..state.items.len() as u32)
            .filter(|&f| {
                state.items[f as usize].alive && state.items[f as usize].base_scope == base
            })
            .collect();
        let mut cx = Cx::new(&plan.program, state, u32::MAX, 0, base as usize, false);
        let mask = conds.iter().enumerate().fold(0u32, |m, (b, terms)| {
            let hit = files.iter().any(|&f| {
                cx.tree(f).order(cx.tree(f).root).into_iter().any(|n| {
                    terms
                        .iter()
                        .any(|t| cx.matches(t, Loc::new(f, n), &mut Default::default()))
                })
            });
            m | ((hit as u32) << b)
        });
        drop(cx);
        for f in files {
            if state.items[f as usize].scope != base + mask {
                state.invalidate(f, state.items[f as usize].set);
                state.items[f as usize].scope = base + mask;
            }
        }
    }
    for pi in 0..plan.phases.len() {
        if !state.aborted() {
            run_phase(plan, pi, state, mount, out_sink, events);
        }
    }
}

fn run_one(plan: &Plan, pi: usize, state: &State, f: u32, mount: &MountFn<'_>) -> ItemResult {
    let (t0, host, phase) = (
        Instant::now(),
        state.items[f as usize].scope as usize,
        &plan.phases[pi],
    );
    let mut cx = Cx::new(&plan.program, state, f, pi as u16, host, true);
    cx.read_key(DepKey::Source(f));
    if cx.state.aborted() {
        cx.s.cut_reason = "abort";
    } else {
        let (mut regions, mut ran, mut i) = (vec![(NONE, host, None)], FxHashSet::default(), 0);
        while let Some(&(start, scope, outer)) = regions.get(i) {
            let at = Loc::new(f, start);
            for (sc, m) in outer.map(|o| (o, true)).into_iter().chain([(scope, false)]) {
                for pass in plan.passes[sc][pi]
                    .iter()
                    .filter(|p| p.mounted == m && ran.insert((start, &p.name)))
                {
                    cx.scope = sc;
                    while !cx.is_cut()
                        && run_pass(&mut cx, plan, mount, at, pass, phase)
                        && pass.repeat
                    {}
                }
            }
            if i == 0 {
                regions.extend(
                    cx.tree(f)
                        .mounts
                        .clone()
                        .into_iter()
                        .map(|(m, s)| (m, s as usize, Some(host))),
                );
            }
            i += 1;
        }
    }
    let deps = cx.take_deps((0, 0, 0, 0));
    let mut tree = if cx.is_cut() {
        cx.s.wrote.clear();
        cx.s.out.clear();
        cx.s.local_tag_vers.clear();
        None
    } else {
        cx.local_tree
    };
    if let Some(ref mut tr) = tree {
        if cx.s.local_tree_rev > 0 && !state.rel.edge_trees.contains(&f) {
            tr.compact(f, &plan.program.scope_kinds);
        } else {
            tr.freeze(&plan.program.scope_kinds);
        }
    }
    ItemResult {
        f,
        tree,
        deps,
        s: cx.s,
        ms: t0.elapsed().as_millis() as u64,
    }
}

fn run_phase(
    plan: &Plan,
    pi: usize,
    state: &mut State,
    mount: &MountFn<'_>,
    out_sink: &dyn OutputSink,
    events: &dyn EventSink,
) {
    let (phase, t0, n) = (&plan.phases[pi], Instant::now(), state.items.len());
    let (mut laps, mut total_items, mut counts) = (0, 0, [0u64; 3]);
    let mut phase_evals = vec![[0u64; 6]; plan.program.functions.len() + 1];
    let memo_cap = if state.cfg.max_memos > 0 {
        state.cfg.max_memos
    } else if state.cfg.drop_memos {
        4_000_000
    } else {
        0
    };

    while !state.aborted() {
        let lap_t0 = Instant::now();
        laps += 1;
        if !state.cfg.reference {
            sync_stale_indexes(&plan.program, pi, state);
        }
        let stale: Vec<u32> = (0..n as u32)
            .into_par_iter()
            .filter(|&f| {
                let it = &state.items[f as usize];
                it.alive
                    && phase.walks.contains(&it.set)
                    && (state.cfg.reference
                        || state
                            .item_deps
                            .get(&(pi, f))
                            .is_none_or(|d| d.iter().any(|&(k, v)| state.rel.version(k) != v)))
            })
            .collect();
        if stale.is_empty() {
            break;
        }
        total_items += stale.len();
        let (mut deltas, parallel, stream_out) = (
            Vec::new(),
            stale.len() >= 16 && !state.cfg.reference,
            state.cfg.drop_memos && laps == 1,
        );

        for chunk in stale.chunks(2048) {
            if state.aborted() {
                break;
            }
            let exec = |&f| run_one(plan, pi, state, f, mount);
            let results: Vec<ItemResult> = if parallel {
                chunk.par_iter().map(exec).collect()
            } else {
                chunk
                    .iter()
                    .take_while(|_| !state.aborted())
                    .map(exec)
                    .collect()
            };
            for mut res in results {
                let f = res.f;
                if let Some(tree) = res.tree {
                    if res.s.local_tree_rev > 0 {
                        state.items[f as usize].version += 1;
                        let set = state.items[f as usize].set;
                        state.rel.bump(DepKey::Tree(f));
                        state.rel.bump(DepKey::Set(set));
                    }
                    state.items[f as usize].tree = tree;
                }
                if !res.s.cut_reason.is_empty() && res.s.cut_reason != "abort" {
                    events.on(Event::ItemCut {
                        phase: &phase.name,
                        file: &state.items[f as usize].tree.name,
                        reason: res.s.cut_reason,
                        ms: res.ms,
                    });
                }
                res.s
                    .local_tag_vers
                    .keys()
                    .for_each(|&k| state.rel.bump(DepKey::Tag(f, k)));
                res.deps.retain(|k, _| match *k {
                    DepKey::Tree(t) if t == f => !phase.exclusive,
                    DepKey::Tag(t, tag) if t == f => {
                        !phase.exclusive && !res.s.local_tag_vers.contains_key(&tag)
                    }
                    _ => true,
                });
                (0..3).for_each(|i| counts[i] += res.s.counts[i]);
                for (dst, src) in phase_evals.iter_mut().zip(res.s.eval_stats) {
                    (0..6).for_each(|i| dst[i] += src[i]);
                }
                if stream_out {
                    if !res.s.out.is_empty() {
                        out_sink.write_bytes(&res.s.out);
                    }
                } else if !res.s.out.is_empty() || state.item_out.contains_key(&(pi, f)) {
                    state.item_out.insert((pi, f), res.s.out.into_boxed_slice());
                }
                deltas.extend(
                    state
                        .rel
                        .diff_item(pi as u16, f, &res.s.wrote, &state.crag.vals),
                );
                state
                    .item_deps
                    .insert((pi, f), res.deps.into_iter().collect());
            }
            if memo_cap > 0 && state.crag.len() >= memo_cap {
                state.crag.evict(memo_cap / 8);
            }
        }

        let flips = state.rel.commit(&deltas);
        events.on(Event::Lap {
            phase: &phase.name,
            lap: laps,
            stale: stale.len(),
            flips,
            ns: lap_t0.elapsed().as_nanos() as u64,
        });
        if flips == 0 {
            break;
        }
    }

    if !state.cfg.drop_memos {
        for f in 0..n as u32 {
            if state.items[f as usize].alive
                && let Some(bytes) = state.item_out.get(&(pi, f))
                && !bytes.is_empty()
            {
                out_sink.write_bytes(bytes);
            }
        }
    }
    if state.cfg.observe {
        let reach_slot = plan.program.functions.len();
        let rows: Vec<_> = phase_evals
            .iter()
            .enumerate()
            .filter_map(|(fi, s)| {
                let sym = if fi == reach_slot {
                    intern("reach")
                } else if let Function::Define(d) = &plan.program.functions[fi] {
                    d.name_sym
                } else {
                    return None;
                };
                Some((sym, s))
            })
            .flat_map(|(sym, s)| {
                s.as_chunks::<2>()
                    .0
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p[0] > 0)
                    .map(move |(o, p)| (sym, o as u8, p[0], p[1]))
            })
            .collect();
        if !rows.is_empty() {
            events.on(Event::EvalSummary {
                phase: &phase.name,
                rows: &rows,
            });
        }
    }
    let memos = state.crag.len();
    if state.cfg.drop_memos {
        state.crag.reset();
        state.rel.clear_ephemeral();
        state.item_deps.clear();
        state.item_out.clear();
    }
    events.on(Event::PhaseEnd {
        phase: &phase.name,
        mode: if phase.exclusive {
            "exclusive"
        } else {
            "shared"
        },
        items: total_items,
        laps,
        edges: state.rel.live_edges,
        memos,
        hits: counts[0],
        misses: counts[1],
        cycles: counts[2],
        ns: t0.elapsed().as_nanos() as u64,
    });
}

fn run_pass(
    cx: &mut Cx<'_>,
    plan: &Plan,
    mount: &MountFn<'_>,
    at: Loc,
    pass: &Pass,
    phase: &Phase,
) -> bool {
    let (f, start, scope) = (at.tree, at.node, cx.scope);
    let t = cx.tree(f);
    if pass.any_kind.is_empty()
        && ((t.kind_mask & pass.kind_mask) == 0
            || !t
                .nodes
                .iter()
                .any(|n| pass.by_kind.contains_key(&n.spec.kind)))
    {
        return false;
    }
    let start = if start == NONE { t.root } else { start };
    let (mut n, mut changed, root, mut env) = (
        t.begin(start, !phase.bottom_up),
        false,
        plan.program.root,
        Env::new(),
    );
    if let Some(ref mut lt) = cx.local_tree {
        lt.born = vec![0; lt.nodes.len() / 64 + 1];
    }
    while n != NONE && !cx.is_cut() {
        let t = cx.tree(f);
        let kind = t.nodes[n as usize].spec.kind;
        let skip = t.mounted(n)
            || (cx.local_tree.is_some()
                && t.born
                    .get(n as usize / 64)
                    .is_none_or(|w| (w >> (n % 64)) & 1 == 1));
        let mut next = None;
        let matches = if skip {
            &[][..]
        } else if (pass.kind_mask & kind_bit(kind)) != 0 {
            pass.by_kind
                .get(&kind)
                .map_or(pass.any_kind.as_slice(), Vec::as_slice)
        } else {
            pass.any_kind.as_slice()
        };
        for run in matches.chunk_by(|a, b| a.0 == b.0) {
            let (g, loc) = (&pass.groups[run[0].0], Loc::new(f, n));
            cx.s.anchor = loc;
            env.clear();
            env.push((root, Val::Node(loc).one()));
            let new: Vec<u32> = cx
                .cases(run.iter().map(|&(_, c)| &g[c]), &mut env)
                .iter()
                .filter_map(|x| x.loc())
                .filter(|l| l.tree == f)
                .map(|l| l.node)
                .collect();
            if new.is_empty() || new == [n] {
                continue;
            }
            cx.apply_staged();
            cx.mark_mutated();
            cx.local_tree_mut(f).replace(n, &new);
            (next, changed) = (Some(new[0]), true);
            break;
        }
        cx.apply_staged();
        for (seat, text, grammar) in std::mem::take(&mut cx.s.mounts) {
            let name = cx.tree(seat.tree).name.clone();
            if let Some((sub, s)) = mount(scope as u32, &grammar, &name, &text) {
                cx.mark_mutated();
                cx.local_tree_mut(seat.tree)
                    .graft(seat.node, plan.mount_kind, &sub, s);
            }
        }
        let t = cx.tree(f);
        n = match next {
            Some(r) if phase.bottom_up => t.step(r, start, false),
            Some(r) => r,
            None => t.step(n, start, !phase.bottom_up),
        };
    }
    changed
}
