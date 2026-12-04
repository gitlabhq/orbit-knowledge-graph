use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::mpsc;
use std::time::Instant;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::exec::store::{Read, Reads};
use crate::observe::Event;
use crate::plan::{At, Plan, Res};
use crate::sentinel::Stop;

type Item = (At, u32);

/// What the scheduler drives: nodes opened while nothing runs, items called in parallel over a
/// shared view and applied one by one as they arrive, and nodes closed with what they wrote.
pub(crate) trait World {
    type Shared: Sync;
    type Sink;
    type Writes: Send;
    fn open(&mut self, at: At) -> Result<Vec<u32>, Stop>;
    fn split(&mut self) -> (&Self::Shared, &mut Self::Sink);
    fn call(shared: &Self::Shared, at: At, part: u32) -> Self::Writes;
    /// Applies one item's writes; returns the reads a later write may requeue it by.
    fn set(
        shared: &Self::Shared,
        sink: &mut Self::Sink,
        at: At,
        part: u32,
        w: Self::Writes,
    ) -> Result<Reads, Stop>;
    /// Ends a node: the writes it made, and whether a stop ended it.
    fn close(&mut self, at: At) -> (Vec<Read>, bool);
    fn capped(&self, name: &str, passes: usize);
    fn release(&mut self, last: &[Res]);
    fn on(shared: &Self::Shared, e: Event<'_>);
}

pub(crate) fn run<W: World>(plan: &Plan, w: &mut W) -> Result<(), Stop> {
    for (at, node) in plan.nodes.iter().enumerate() {
        W::on(
            w.split().0,
            Event::Plan {
                at: at as u32,
                name: &node.name,
            },
        );
    }
    let mut readers: FxHashMap<Read, FxHashSet<Item>> = FxHashMap::default();
    let mut read: FxHashMap<Item, Reads> = FxHashMap::default();
    let mut at = 0;
    while let Some(scc) = plan.sccs.iter().find(|s| s.nodes.start == at) {
        if !scc.cyclic {
            let end = (plan.sccs.iter().skip_while(|s| s.nodes.start < at))
                .take_while(|s| !s.cyclic)
                .last()
                .map_or(scc.nodes.end, |s| s.nodes.end);
            items(plan, w, at..end, None, 0)?;
            release(plan, w, at..end);
            at = end;
            continue;
        }
        let (mut now, mut next) = (BTreeMap::<At, BTreeSet<u32>>::new(), BTreeMap::new());
        'passes: for pass in 0..plan.passes.max(1) as u32 {
            for at in scc.nodes.clone() {
                let only = match pass {
                    0 => None,
                    _ => match now.remove(&at) {
                        Some(parts) => Some(parts),
                        None => continue,
                    },
                };
                let (done, delta, stopped) = items(plan, w, at..at + 1, only, pass)?;
                for (item, reads) in done {
                    for r in read.remove(&item).unwrap_or_default() {
                        readers.get_mut(&r).map(|s| s.remove(&item));
                    }
                    reads
                        .iter()
                        .for_each(|&r| _ = readers.entry(r).or_default().insert(item));
                    read.insert(item, reads);
                }
                if stopped {
                    break 'passes;
                }
                let met: BTreeSet<Item> = delta
                    .iter()
                    .filter_map(|d| readers.get(d))
                    .flatten()
                    .copied()
                    .collect();
                for (node, part) in met.into_iter().filter(|i| scc.nodes.contains(&i.0)) {
                    let queue = match node > at {
                        true if pass == 0 => continue,
                        true => &mut now,
                        false => &mut next,
                    };
                    if queue.entry(node).or_default().insert(part) {
                        let pass = pass + u32::from(node <= at);
                        W::on(w.split().0, Event::Requeued { node, part, pass });
                    }
                }
            }
            now = std::mem::take(&mut next);
            if now.is_empty() {
                break;
            }
            if pass + 1 == plan.passes as u32 {
                let names: Vec<&str> = scc
                    .nodes
                    .clone()
                    .map(|n| plan.nodes[n as usize].name.as_str())
                    .collect();
                w.capped(&names.join("+"), plan.passes);
            }
        }
        release(plan, w, scc.nodes.clone());
        at = scc.nodes.end;
    }
    Ok(())
}

/// Lets go of what nodes read last.
fn release<W: World>(plan: &Plan, w: &mut W, nodes: Range<At>) {
    let later = &plan.nodes[nodes.end as usize..];
    let last: Vec<Res> = (plan.nodes[nodes.start as usize..nodes.end as usize].iter())
        .flat_map(|n| n.reads.iter().copied())
        .filter(|&r| !later.iter().any(|n| n.reads.iter().any(|&o| o.overlaps(r))))
        .collect();
    w.release(&last);
}

type Done = (Vec<(Item, Reads)>, Vec<Read>, bool);

/// Runs nodes' items as their inputs become final: an item waits for the earlier writer's item of
/// its own partition where it reads at Part grain, and for every item of the earlier writer
/// otherwise. A node opens once nothing runs and the writers it waits on whole are closed.
fn items<W: World>(
    plan: &Plan,
    w: &mut W,
    nodes: Range<At>,
    only: Option<BTreeSet<u32>>,
    pass: u32,
) -> Result<Done, Stop> {
    let local = |n: At| (n - nodes.start) as usize;
    let count = nodes.len();
    let mut parts: Vec<Option<Vec<u32>>> = vec![None; count];
    let mut done: Vec<FxHashSet<u32>> = vec![FxHashSet::default(); count];
    let mut started: Vec<FxHashSet<u32>> = vec![FxHashSet::default(); count];
    let mut closed = vec![false; count];
    let (mut out, mut delta, mut stopped) = (Vec::new(), Vec::new(), false);
    let waits = |n: At| {
        plan.nodes[n as usize]
            .waits
            .iter()
            .filter(|(w, _)| nodes.contains(w))
    };
    while closed.iter().any(|c| !c) {
        for n in nodes.clone() {
            let ready = waits(n).all(|&(w, part)| {
                if part {
                    parts[local(w)].is_some()
                } else {
                    closed[local(w)]
                }
            });
            if parts[local(n)].is_none() && ready {
                let opened = w
                    .open(n)?
                    .into_iter()
                    .filter(|p| only.as_ref().is_none_or(|o| o.contains(p)));
                parts[local(n)] = Some(opened.collect());
            }
        }
        let free = |n: At, p: u32, done: &[FxHashSet<u32>], started: &[FxHashSet<u32>]| {
            !started[local(n)].contains(&p)
                && waits(n).all(|&(w, _)| {
                    let had = parts[local(w)].as_ref().is_some_and(|ps| ps.contains(&p));
                    !had || done[local(w)].contains(&p)
                })
        };
        let mut ready: Vec<Item> = Vec::new();
        for n in nodes.clone() {
            for &p in parts[local(n)].iter().flatten() {
                if free(n, p, &done, &started) {
                    started[local(n)].insert(p);
                    ready.push((n, p));
                }
            }
        }
        let (shared, sink) = w.split();
        let (tx, rx) = mpsc::channel();
        let mut result = Ok(());
        rayon::in_place_scope(|s| {
            let mut flying = 0usize;
            loop {
                for (at, part) in ready.drain(..) {
                    let tx = tx.clone();
                    flying += 1;
                    s.spawn(move |_| {
                        let start = Instant::now();
                        let writes = W::call(shared, at, part);
                        let ns = start.elapsed().as_nanos() as u64;
                        W::on(
                            shared,
                            Event::Ran {
                                node: at,
                                part,
                                pass,
                                ns,
                            },
                        );
                        _ = tx.send((at, part, writes));
                    });
                }
                if flying == 0 {
                    break;
                }
                let Some((at, part, writes)) = arrive(&rx) else {
                    break;
                };
                flying -= 1;
                match W::set(shared, sink, at, part, writes) {
                    Ok(reads) => out.push(((at, part), reads)),
                    Err(stop) => result = Err(stop),
                }
                done[local(at)].insert(part);
                for n in (at + 1..nodes.end).filter(|&n| {
                    parts[local(n)]
                        .as_ref()
                        .is_some_and(|ps| ps.contains(&part))
                }) {
                    if result.is_ok() && free(n, part, &done, &started) {
                        started[local(n)].insert(part);
                        ready.push((n, part));
                    }
                }
            }
        });
        result?;
        for n in nodes.clone() {
            let all = parts[local(n)]
                .as_ref()
                .is_some_and(|ps| ps.iter().all(|p| done[local(n)].contains(p)));
            if !closed[local(n)] && all {
                closed[local(n)] = true;
                let (d, s) = w.close(n);
                delta.extend(d);
                stopped |= s;
            }
        }
    }
    out.sort_unstable_by_key(|d| d.0);
    Ok((out, delta, stopped))
}

/// The next result; while none has arrived the coordinator runs queued work, so a coordinator on a
/// pool thread never starves the pool.
fn arrive<T>(rx: &mpsc::Receiver<T>) -> Option<T> {
    loop {
        match rx.try_recv() {
            Ok(got) => return Some(got),
            Err(mpsc::TryRecvError::Disconnected) => return None,
            Err(mpsc::TryRecvError::Empty) => {
                if rayon::yield_now() != Some(rayon::Yield::Executed) {
                    match rx.recv_timeout(std::time::Duration::from_micros(200)) {
                        Ok(got) => return Some(got),
                        Err(mpsc::RecvTimeoutError::Disconnected) => return None,
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                    }
                }
            }
        }
    }
}
