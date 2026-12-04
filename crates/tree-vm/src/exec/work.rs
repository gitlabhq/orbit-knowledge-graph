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

/// Nodes open and close while nothing runs; items run in parallel over the shared view and apply
/// one by one as they arrive.
pub(crate) trait World {
    type Shared: Sync;
    type Sink;
    type Writes: Send;
    fn open(&mut self, at: At) -> Result<Vec<u32>, Stop>;
    fn split(&mut self) -> (&Self::Shared, &mut Self::Sink);
    fn call(shared: &Self::Shared, at: At, part: u32) -> Self::Writes;
    fn set(
        shared: &Self::Shared,
        sink: &mut Self::Sink,
        at: At,
        part: u32,
        w: Self::Writes,
    ) -> Result<Reads, Stop>;
    /// The node's writes as reads, and whether a stop ended it; lets go of what no later node reads.
    fn close(&mut self, at: At, last: &[Res]) -> (Vec<Read>, bool);
    fn on(shared: &Self::Shared, e: Event<'_>);
}

/// Runs each SCC: an acyclic run of them once, a cycle node by node in passes until no write meets
/// a read of its items, at most the plan's pass cap.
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
    let mut readers: FxHashMap<Read, BTreeSet<Item>> = FxHashMap::default();
    let mut sccs = plan.sccs.iter().peekable();
    while let Some(scc) = sccs.next() {
        if !scc.cyclic {
            let mut end = scc.nodes.end;
            while let Some(next) = sccs.next_if(|s| !s.cyclic) {
                end = next.nodes.end;
            }
            items(plan, w, scc.nodes.start..end, None, 0)?;
            continue;
        }
        let mut todo: BTreeMap<At, Option<BTreeSet<u32>>> =
            scc.nodes.clone().map(|n| (n, None)).collect();
        'passes: for pass in 0.. {
            if pass == plan.passes.max(1) {
                let cut = Stop::cut(
                    plan.nodes[scc.nodes.start as usize].name.clone(),
                    "",
                    pass as u64,
                    pass as u64,
                );
                W::on(w.split().0, Event::Killed(&cut));
                break;
            }
            let mut next = BTreeMap::new();
            while let Some((at, only)) = todo.pop_first() {
                let (done, delta, stopped) = items(plan, w, at..at + 1, only, pass as u32)?;
                for (item, reads) in done {
                    readers.values_mut().for_each(|r| _ = r.remove(&item));
                    reads
                        .iter()
                        .for_each(|&r| _ = readers.entry(r).or_default().insert(item));
                }
                if stopped {
                    break 'passes;
                }
                for &(node, part) in delta.iter().filter_map(|d| readers.get(d)).flatten() {
                    let (queue, pass) = match node > at {
                        true if pass == 0 => continue,
                        true => (&mut todo, pass),
                        false => (&mut next, pass + 1),
                    };
                    if queue
                        .entry(node)
                        .or_insert_with(|| Some(BTreeSet::new()))
                        .get_or_insert_default()
                        .insert(part)
                    {
                        W::on(
                            w.split().0,
                            Event::Requeued {
                                node,
                                part,
                                pass: pass as u32,
                            },
                        );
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

type Done = (Vec<(Item, Reads)>, Vec<Read>, bool);

/// Runs nodes' items as their inputs become final: an item waits for the earlier writer's item of
/// its own partition where the plan says so, and a node opens once the writers it waits on whole
/// have closed.
fn items<W: World>(
    plan: &Plan,
    w: &mut W,
    nodes: Range<At>,
    only: Option<BTreeSet<u32>>,
    pass: u32,
) -> Result<Done, Stop> {
    let (mut parts, mut left) = (
        BTreeMap::<At, Vec<u32>>::new(),
        FxHashSet::<Item>::default(),
    );
    let (mut out, mut delta, mut stopped) = (Vec::new(), Vec::new(), false);
    let waits = |n: At| {
        plan.nodes[n as usize]
            .waits
            .iter()
            .filter(|(w, _)| nodes.contains(w))
    };
    let mut closed = BTreeSet::new();
    while closed.len() < nodes.len() {
        for n in nodes.clone() {
            if parts.contains_key(&n) {
                continue;
            }
            if waits(n).all(|&(w, part)| closed.contains(&w) || part && parts.contains_key(&w)) {
                let opened = w
                    .open(n)?
                    .into_iter()
                    .filter(|p| only.as_ref().is_none_or(|o| o.contains(p)));
                parts.insert(n, opened.inspect(|&p| _ = left.insert((n, p))).collect());
            }
        }
        let free = |(n, p): Item, left: &FxHashSet<Item>| {
            left.contains(&(n, p)) && waits(n).all(|&(w, _)| !left.contains(&(w, p)))
        };
        let mut ready: Vec<Item> = left.iter().copied().filter(|&i| free(i, &left)).collect();
        ready.sort_unstable();
        let mut started: FxHashSet<Item> = ready.iter().copied().collect();
        let (shared, sink) = w.split();
        let (tx, rx) = mpsc::channel();
        let mut result = Ok(());
        rayon::in_place_scope(|s| {
            let mut flying = 0;
            loop {
                for (at, part) in ready.drain(..) {
                    let tx = tx.clone();
                    flying += 1;
                    s.spawn(move |_| {
                        let start = Instant::now();
                        let writes = W::call(shared, at, part);
                        W::on(
                            shared,
                            Event::Ran {
                                node: at,
                                part,
                                pass,
                                ns: start.elapsed().as_nanos() as u64,
                            },
                        );
                        _ = tx.send((at, part, writes));
                    });
                }
                if flying == 0 {
                    break;
                }
                let (at, part, writes) = rx.recv().expect("a spawned item sends");
                flying -= 1;
                match W::set(shared, sink, at, part, writes) {
                    Ok(reads) => out.push(((at, part), reads)),
                    Err(stop) => result = Err(stop),
                }
                left.remove(&(at, part));
                let next = parts
                    .iter()
                    .filter(|&(&n, ps)| n > at && ps.contains(&part))
                    .map(|(&n, _)| (n, part));
                ready.extend(
                    next.filter(|&i| result.is_ok() && free(i, &left) && started.insert(i)),
                );
            }
        });
        result?;
        for n in nodes.clone() {
            if closed.contains(&n) || !parts.contains_key(&n) {
                continue;
            }
            if left.iter().any(|i| i.0 == n) {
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
            let (d, s) = w.close(n, &last);
            delta.extend(d);
            stopped |= s;
        }
    }
    out.sort_unstable_by_key(|d| d.0);
    Ok((out, delta, stopped))
}
