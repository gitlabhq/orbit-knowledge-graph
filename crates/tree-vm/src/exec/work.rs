use std::collections::{BTreeMap, BTreeSet};

use rayon::prelude::*;
use rustc_hash::FxHashMap;

use crate::exec::res::Delta;
use crate::plan::{At, Plan, Res};
use crate::sentinel::Stop;

/// What the scheduler drives: partitions, a summary per partition, epochs, and one op call shape.
pub(crate) trait World: Sync {
    type Held: Send;
    type Writes: Send;
    fn open(&mut self, at: At) -> Result<Vec<u32>, Stop>;
    fn holds(&self, part: u32, kinds: &[u16]) -> bool;
    fn epoch(&self, res: Res) -> u64;
    fn take(&mut self, at: At, part: u32) -> Self::Held;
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
    let mut at = (!plan.nodes.is_empty()).then_some(0);
    while let Some(node) = at {
        at = match plan.loop_at(node) {
            Some((last, watch, cap, name)) => {
                work.looped(node, last, watch, cap, name)?;
                plan.then(last)
            }
            None => {
                work.node(node, None, &mut Vec::new())?;
                plan.then(node)
            }
        };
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
                let ended = self.node(at, parts, &mut deltas)?;
                for (node, part) in deltas
                    .into_iter()
                    .filter(|d| d.res == watch)
                    .flat_map(|d| d.readers)
                {
                    if (first..=last).contains(&node) {
                        match node > at {
                            true => pending.entry(node).or_default().insert(part),
                            false => next.entry(node).or_default().insert(part),
                        };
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
        let owns = node
            .fan_out
            .is_some_and(|f| node.writes.iter().any(|w| w.overlaps(f)));
        let w = &mut *self.w;
        let done: Vec<(Option<W::Held>, W::Writes)> = match owns {
            true => {
                let mut held: Vec<W::Held> = parts.iter().map(|&p| w.take(at, p)).collect();
                let w = &*w;
                let writes: Vec<W::Writes> = (held.par_iter_mut().zip(&parts))
                    .map(|(h, &p)| w.call(at, p, Some(h)))
                    .collect();
                held.into_iter().map(Some).zip(writes).collect()
            }
            false => {
                let w = &*w;
                parts
                    .par_iter()
                    .map(|&p| (None, w.call(at, p, None)))
                    .collect()
            }
        };
        for (&p, (held, writes)) in parts.iter().zip(done) {
            deltas.extend(self.w.set(at, p, held, writes)?);
            self.ran.insert((at, p), reads.clone());
        }
        Ok(self.w.close(at))
    }
}
