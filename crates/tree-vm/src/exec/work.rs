use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::mpsc;
use std::time::Instant;

use rustc_hash::FxHashSet;

use crate::exec::ops::{Context, State};
use crate::exec::store::{Read, Store};
use crate::observe::Event;
use crate::plan::{At, Plan, Res};
use crate::sentinel::Stop;

type Item = (At, u32);

/// Runs the plan's SCCs in order: a run of acyclic ones once, a cycle node by node in passes until
/// no write meets what its items read, at most the plan's pass cap.
pub(crate) fn run(plan: &Plan, cx: &mut Context<'_>, state: &mut State) -> Result<(), Stop> {
    for (at, node) in plan.nodes.iter().enumerate() {
        cx.on(Event::Plan {
            at: at as u32,
            name: &node.name,
        });
    }
    let mut readers: Store<Item, ()> = Store::default();
    let mut sccs = plan.sccs.iter().peekable();
    while let Some(scc) = sccs.next() {
        if !scc.cyclic {
            let mut end = scc.nodes.end;
            while let Some(next) = sccs.next_if(|s| !s.cyclic) {
                end = next.nodes.end;
            }
            items(plan, cx, state, scc.nodes.start..end, None, 0, None)?;
            continue;
        }
        let mut todo: BTreeMap<At, Option<BTreeSet<u32>>> =
            scc.nodes.clone().map(|n| (n, None)).collect();
        'passes: for pass in 0.. {
            if pass == plan.passes.max(1) {
                let name = plan.nodes[scc.nodes.start as usize].name.clone();
                cx.on(Event::Killed(&Stop::cut(
                    name,
                    "",
                    pass as u64,
                    pass as u64,
                )));
                break;
            }
            let mut next = BTreeMap::new();
            while let Some((at, only)) = todo.pop_first() {
                let (delta, stopped) = items(
                    plan,
                    cx,
                    state,
                    at..at + 1,
                    only,
                    pass as u32,
                    Some(&mut readers),
                )?;
                if stopped {
                    break 'passes;
                }
                for (node, part) in readers.drop(&delta) {
                    let (queue, pass) = match node > at {
                        true if pass == 0 => continue,
                        true => (&mut todo, pass),
                        false => (&mut next, pass + 1),
                    };
                    let parts = queue.entry(node).or_insert_with(|| Some(BTreeSet::new()));
                    if parts.get_or_insert_default().insert(part) {
                        cx.on(Event::Requeued {
                            node,
                            part,
                            pass: pass as u32,
                        });
                    }
                }
            }
            todo = next;
            if todo.is_empty() {
                break;
            }
        }
    }
    Ok(())
}

/// Runs nodes' items, each once the items it waits on are done: the earlier writer's item of its
/// own partition where the plan says so, every item of the earlier writer otherwise. Outputs apply
/// as they arrive, and in a cycle their reads are kept to requeue them by; a node closes when its last item has applied.
fn items(
    plan: &Plan,
    cx: &mut Context<'_>,
    state: &mut State,
    nodes: Range<At>,
    only: Option<BTreeSet<u32>>,
    pass: u32,
    mut readers: Option<&mut Store<Item, ()>>,
) -> Result<(Vec<Read>, bool), Stop> {
    let waits = |n: At| {
        plan.nodes[n as usize]
            .waits
            .iter()
            .filter(|(w, _)| nodes.contains(w))
    };
    let (mut parts, mut left) = (
        BTreeMap::<At, Vec<u32>>::new(),
        FxHashSet::<Item>::default(),
    );
    let (mut closed, mut delta, mut stopped) = (BTreeSet::new(), Vec::new(), false);
    while closed.len() < nodes.len() {
        for n in nodes.clone() {
            if !parts.contains_key(&n)
                && waits(n).all(|&(w, part)| closed.contains(&w) || part && parts.contains_key(&w))
            {
                let opened = cx.open(state, n, only.as_ref())?;
                left.extend(opened.iter().map(|&p| (n, p)));
                parts.insert(n, opened);
            }
        }
        let ready = |(n, p): Item, left: &FxHashSet<Item>| {
            left.contains(&(n, p)) && waits(n).all(|&(w, _)| !left.contains(&(w, p)))
        };
        let mut todo: Vec<Item> = left.iter().copied().filter(|&i| ready(i, &left)).collect();
        todo.sort_unstable();
        let mut started: FxHashSet<Item> = todo.iter().copied().collect();
        let shared: &Context<'_> = cx;
        let (tx, rx) = mpsc::channel();
        let mut result = Ok(());
        rayon::in_place_scope(|s| {
            let mut running = 0;
            loop {
                for (at, part) in todo.drain(..) {
                    let tx = tx.clone();
                    running += 1;
                    s.spawn(move |_| {
                        let start = Instant::now();
                        let output = shared.call(at, part);
                        let ns = start.elapsed().as_nanos() as u64;
                        shared.on(Event::Ran {
                            node: at,
                            part,
                            pass,
                            ns,
                        });
                        _ = tx.send((at, part, output));
                    });
                }
                if running == 0 {
                    break;
                }
                let (at, part, output) = rx.recv().expect("a running item sends its output");
                running -= 1;
                match shared.apply(state, at, part, output) {
                    Ok(reads) => readers
                        .as_deref_mut()
                        .into_iter()
                        .for_each(|r| r.put(&reads, (at, part), ())),
                    Err(stop) => result = Err(stop),
                }
                left.remove(&(at, part));
                let next = parts
                    .iter()
                    .filter(|&(&n, ps)| n > at && ps.contains(&part))
                    .map(|(&n, _)| (n, part));
                todo.extend(
                    next.filter(|&i| result.is_ok() && ready(i, &left) && started.insert(i)),
                );
            }
        });
        result?;
        for n in nodes.clone() {
            if closed.contains(&n) || !parts.contains_key(&n) || left.iter().any(|i| i.0 == n) {
                continue;
            }
            closed.insert(n);
            let open = (nodes.clone().filter(|m| !closed.contains(m)))
                .chain(nodes.end..plan.nodes.len() as At);
            let reads: Vec<Res> = open
                .flat_map(|m| plan.nodes[m as usize].reads.iter().copied())
                .collect();
            let last: Vec<Res> = (plan.nodes[n as usize].reads.iter().copied())
                .filter(|&r| !reads.iter().any(|&o| o.overlaps(r)))
                .collect();
            let (d, s) = cx.close(state, n, &last);
            delta.extend(d);
            stopped |= s;
        }
    }
    Ok((delta, stopped))
}
