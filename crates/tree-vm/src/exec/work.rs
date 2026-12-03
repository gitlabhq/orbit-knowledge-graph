use std::collections::{BTreeMap, BTreeSet};

use std::time::Instant;

use rayon::prelude::*;
use rustc_hash::FxHashMap;

use crate::exec::res::Delta;
use crate::observe::Event;
use crate::plan::{At, Plan, Res};
use crate::sentinel::Stop;

/// What the scheduler drives: partitions, a summary per partition, epochs, and one op call shape.
pub(crate) trait World: Sync {
    type Held: Send;
    type Writes: Send;
    fn open(&mut self, at: At) -> Result<Vec<u32>, Stop>;
    fn holds(&self, part: u32, kinds: &[u16]) -> bool;
    fn epoch(&self, res: Res) -> u64;
    /// Moves a partition out of the resource the node writes, when it owns it.
    fn take(&mut self, at: At, part: u32) -> Option<Self::Held>;
    fn call(&self, at: At, part: u32, held: Option<&mut Self::Held>) -> Self::Writes;
    fn set(
        &mut self,
        at: At,
        part: u32,
        held: Option<Self::Held>,
        w: Self::Writes,
    ) -> Result<Vec<Delta>, Stop>;
    /// Ends a node's batch; true when a stop ended it.
    fn close(&mut self, at: At) -> bool;
    fn capped(&self, name: &str, passes: usize);
    /// Lets go of what a node's partitions kept, and of what derives from the resources it read last.
    fn release(&mut self, at: At, last: &[Res]);
    fn on(&self, e: Event<'_>);
}

pub(crate) struct Work<'p, W> {
    plan: &'p Plan,
    w: &'p mut W,
    ran: FxHashMap<(At, u32), Vec<u64>>,
}

pub(crate) fn run<W: World>(plan: &Plan, w: &mut W) -> Result<(), Stop> {
    let mut work = Work {
        plan,
        w,
        ran: FxHashMap::default(),
    };
    for (at, node) in plan.nodes.iter().enumerate() {
        let name = &node.name;
        work.w.on(Event::Plan {
            at: at as u32,
            name,
        });
    }
    let last: Vec<Vec<Res>> = (plan.nodes.iter().enumerate())
        .map(|(at, node)| {
            let later = &plan.nodes[at + 1..];
            (node.reads.iter().copied())
                .filter(|&r| !later.iter().any(|n| n.reads.iter().any(|&o| o.overlaps(r))))
                .collect()
        })
        .collect();
    let mut at = (!plan.nodes.is_empty()).then_some(0);
    while let Some(node) = at {
        let end = match plan.loop_at(node) {
            Some((last, watch, cap, name)) => {
                work.looped(node, last, watch, cap, name)?;
                last
            }
            None => {
                work.node(node, None, 0, &mut Vec::new())?;
                node
            }
        };
        (node..=end).for_each(|n| work.w.release(n, &last[n as usize]));
        at = plan.then(end);
    }
    Ok(())
}

impl<W: World> Work<'_, W> {
    /// Runs a loop region: every partition first, then the readers of what `watch` changed, until none
    /// or the cap; a reader after the writer runs in the same pass.
    fn looped(
        &mut self,
        first: At,
        last: At,
        watch: Res,
        cap: usize,
        name: &str,
    ) -> Result<(), Stop> {
        let mut pending: BTreeMap<At, BTreeSet<u32>> = BTreeMap::new();
        for pass in 0.. {
            let mut next: BTreeMap<At, BTreeSet<u32>> = BTreeMap::new();
            for at in first..=last {
                let parts = match pass {
                    0 => None,
                    _ => match pending.remove(&at) {
                        Some(parts) => Some(parts),
                        None => continue,
                    },
                };
                let mut deltas = Vec::new();
                let ended = self.node(at, parts, pass as u32, &mut deltas)?;
                for (node, part) in deltas
                    .into_iter()
                    .filter(|d| d.res == watch)
                    .flat_map(|d| d.readers)
                {
                    if (first..=last).contains(&node) {
                        let (queue, pass) = match node > at {
                            true => (&mut pending, pass as u32),
                            false => (&mut next, pass as u32 + 1),
                        };
                        if queue.entry(node).or_default().insert(part) {
                            let by = watch.name();
                            self.w.on(Event::Requeued {
                                node,
                                part,
                                pass,
                                by,
                            });
                        }
                    }
                }
                if ended {
                    return Ok(());
                }
            }
            pending = next;
            if pending.is_empty() {
                return Ok(());
            }
            if pass + 1 == cap {
                self.w.capped(name, cap);
                return Ok(());
            }
        }
        Ok(())
    }

    /// Fans a node out over its partitions in one parallel batch, then applies each partition's writes.
    fn node(
        &mut self,
        at: At,
        only: Option<BTreeSet<u32>>,
        pass: u32,
        deltas: &mut Vec<Delta>,
    ) -> Result<bool, Stop> {
        let node = &self.plan.nodes[at as usize];
        let reads: Vec<u64> = node.reads.iter().map(|&r| self.w.epoch(r)).collect();
        let parts: Vec<u32> = (self.w.open(at)?.into_iter())
            .filter(|p| only.as_ref().is_none_or(|o| o.contains(p)))
            .filter(|&p| {
                node.needs
                    .as_ref()
                    .is_none_or(|(_, kinds)| self.w.holds(p, kinds))
            })
            .filter(|&p| only.is_none() || self.ran.get(&(at, p)) != Some(&reads))
            .collect();
        let mut held: Vec<Option<W::Held>> = parts.iter().map(|&p| self.w.take(at, p)).collect();
        let w = &*self.w;
        let writes: Vec<W::Writes> = (held.par_iter_mut().zip(&parts))
            .map(|(h, &p)| {
                let start = Instant::now();
                let writes = w.call(at, p, h.as_mut());
                let ns = start.elapsed().as_nanos() as u64;
                w.on(Event::Ran {
                    node: at,
                    part: p,
                    pass,
                    ns,
                });
                writes
            })
            .collect();
        let done = held.into_iter().zip(writes);
        for (&p, (held, writes)) in parts.iter().zip(done) {
            deltas.extend(self.w.set(at, p, held, writes)?);
            self.ran.insert((at, p), reads.clone());
        }
        Ok(self.w.close(at))
    }
}
