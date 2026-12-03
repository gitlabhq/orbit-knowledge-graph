use std::collections::BTreeMap;
use std::sync::OnceLock;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::{Failure, Fingerprint};
use crate::plan::{At, Res};
use crate::program::TreeSets;
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::tree::graph::{End, ends};
use crate::tree::symbols::{TreeSet, Vocab};
use crate::tree::value::Loc;
use crate::tree::{Edge, EdgeAttribute, NodeSpec, Slot, Tree, settle_group};

pub(crate) type Piece = FxHashMap<((u32, Id<NodeSpec>), u32), Vec<(u32, Id<NodeSpec>)>>;
pub(crate) type Pieces = Box<[OnceLock<Piece>]>;
pub(crate) type SetIndex = FxHashMap<u32, Vec<Loc>>;
pub(crate) type Tails = FxHashMap<u32, Vec<u32>>;

/// What changed in a resource, and the partitions that read the change: (node, partition).
pub(crate) struct Delta {
    pub(crate) res: Res,
    pub(crate) readers: Vec<(At, u32)>,
}

/// One epoch per resource; a write moves its resource's.
#[derive(Default)]
pub(crate) struct Epochs(FxHashMap<u64, u64>);

impl Epochs {
    fn keys(res: Res) -> impl Iterator<Item = u64> {
        let (sets, tag) = match res {
            Res::Trees { sets, .. } => (sets.0, 0),
            Res::Edges => (1, 1),
            Res::Texts => (1, 2),
            Res::Parsed => (1, 3),
            Res::Failures => (1, 4),
            Res::Rows => (1, 5),
            Res::Inputs => (1, 6),
        };
        (0..64)
            .filter(move |b| sets & (1 << b) != 0)
            .map(move |b| tag << 8 | b)
    }

    pub(crate) fn get(&self, res: Res) -> u64 {
        Self::keys(res)
            .map(|k| self.0.get(&k).copied().unwrap_or(0))
            .sum()
    }

    pub(crate) fn bump(&mut self, res: Res) {
        Self::keys(res).for_each(|k| *self.0.entry(k).or_default() += 1);
    }
}

/// The trees of every set at their permanent slot ids. A slot is settled, numbered for readers, or
/// open to structural writes; each slot's epoch moves when it is written, placed or dropped.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Trees {
    pub(crate) slots: Vec<Option<Slot>>,
    pub(crate) input: Id<TreeSet>,
    #[rkyv(with = rkyv::with::Skip)]
    settled: FxHashSet<u32>,
    #[rkyv(with = rkyv::with::Skip)]
    epochs: FxHashMap<u32, u64>,
    #[rkyv(with = rkyv::with::Skip)]
    clock: u64,
}

impl Trees {
    pub(crate) fn live(&self) -> impl Iterator<Item = (u32, &Slot)> {
        (self.slots.iter().enumerate()).filter_map(|(s, slot)| Some((s as u32, slot.as_ref()?)))
    }

    pub(crate) fn of(&self, sets: TreeSets) -> impl Iterator<Item = u32> + '_ {
        self.live()
            .filter(move |(_, slot)| sets.has(slot.set))
            .map(|(s, _)| s)
    }

    pub(crate) fn epoch(&self, s: u32) -> u64 {
        self.epochs.get(&s).copied().unwrap_or(0)
    }

    pub(crate) fn wrote(&mut self, s: u32) {
        self.clock += 1;
        self.epochs.insert(s, self.clock);
        self.settled.remove(&s);
    }

    /// Puts a slot at the lowest free id, then past the end.
    pub(crate) fn place(&mut self, slot: Slot) -> u32 {
        let s = match self.slots.iter().position(Option::is_none) {
            Some(s) => s,
            None => {
                self.slots.push(None);
                self.slots.len() - 1
            }
        };
        self.slots[s] = Some(slot);
        self.wrote(s as u32);
        s as u32
    }

    pub(crate) fn drop(&mut self, s: u32) -> Option<Slot> {
        self.wrote(s);
        self.slots.get_mut(s as usize)?.take()
    }

    /// Numbers slots' trees for readers; an input's group first orders its mounted trees.
    pub(crate) fn settle(&mut self, slots: &[u32], vocab: Vocab<'_>) {
        let input = self.input;
        let todo: Vec<u32> = slots
            .iter()
            .copied()
            .filter(|s| !self.settled.contains(s))
            .collect();
        let mut held: Vec<(u32, Slot)> = todo
            .iter()
            .filter_map(|&s| Some((s, self.slots[s as usize].take()?)))
            .collect();
        held.par_iter_mut()
            .for_each(|(_, slot)| match slot.set == input {
                true => settle_group(slot, vocab),
                false => slot.trees.iter_mut().for_each(Tree::settle),
            });
        for (s, slot) in held {
            self.slots[s as usize] = Some(slot);
            self.settled.insert(s);
        }
    }

    /// Opens slots' trees to structural writes; a settled tree keeps its numbers from then on.
    pub(crate) fn reopen(&mut self, slots: &[u32]) {
        for &s in slots {
            if self.settled.remove(&s)
                && let Some(slot) = &mut self.slots[s as usize]
            {
                slot.trees.iter_mut().for_each(Tree::reopen);
            }
        }
    }
}

/// Who contributed an edge: `(false, slot, node)` before the sets settle, kept across runs, or
/// `(true, node, slot)` after, which each run recomputes.
pub(crate) type Owner = (bool, u32, u32);

/// Edges as each owner's contribution plus a count per edge; set semantics live here only.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Edges {
    by_owner: BTreeMap<Owner, Vec<Edge>>,
    #[rkyv(with = rkyv::with::Skip)]
    count: FxHashMap<Edge, u32>,
    #[rkyv(with = rkyv::with::Skip)]
    reads: FxHashMap<Owner, FxHashSet<End>>,
}

impl Edges {
    /// Each distinct edge once, in owner order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Edge> {
        let mut seen = FxHashSet::default();
        self.by_owner
            .values()
            .flatten()
            .filter(move |e| seen.insert(**e))
    }

    pub(crate) fn recount(&mut self) {
        self.count.clear();
        for e in self.by_owner.values().flatten() {
            *self.count.entry(*e).or_default() += 1;
        }
    }

    /// Replaces an owner's contribution; the delta is the ends of edges whose count crossed zero.
    pub(crate) fn set(
        &mut self,
        owner: Owner,
        mut edges: Vec<Edge>,
        reads: FxHashSet<End>,
        attributes: &[EdgeAttribute],
    ) -> Option<Delta> {
        let mut seen = FxHashSet::default();
        edges.retain(|e| seen.insert(*e));
        let old = self.by_owner.remove(&owner).unwrap_or_default();
        let kept: FxHashSet<Edge> = old.iter().copied().collect();
        let mut changed: FxHashSet<End> = FxHashSet::default();
        for e in old.iter().filter(|e| !seen.contains(e)) {
            let n = self.count.get_mut(e).expect("a counted edge");
            *n -= 1;
            if *n == 0 {
                self.count.remove(e);
                changed.extend(ends(attributes, e));
            }
        }
        for e in edges.iter().filter(|e| !kept.contains(e)) {
            let n = self.count.entry(*e).or_default();
            *n += 1;
            if *n == 1 {
                changed.extend(ends(attributes, e));
            }
        }
        if !edges.is_empty() {
            self.by_owner.insert(owner, edges);
        }
        self.reads.insert(owner, reads);
        if changed.is_empty() {
            return None;
        }
        let readers = (self.reads.iter())
            .filter(|(_, r)| r.iter().any(|end| changed.contains(end)))
            .filter(|((after, ..), _)| *after)
            .map(|(&(_, node, part), _)| (node, part))
            .collect();
        Some(Delta {
            res: Res::Edges,
            readers,
        })
    }

    /// Drops the contributions this run recomputes and those of slots that left.
    pub(crate) fn drop_where(&mut self, gone: impl Fn(Owner) -> bool) {
        self.by_owner.retain(|&owner, _| !gone(owner));
        self.reads.clear();
        self.recount();
    }
}

/// Rows as each partition's contribution, so a re-run replaces what it wrote.
#[derive(Default)]
pub(crate) struct Rows(BTreeMap<(At, u32), (Vec<Row>, Counters)>);

impl Rows {
    pub(crate) fn set(&mut self, owner: (At, u32), rows: Vec<Row>, counters: Counters) {
        self.0.insert(owner, (rows, counters));
    }

    pub(crate) fn take(self) -> (Vec<Row>, Counters) {
        let mut counters = Counters::default();
        let mut rows = Vec::new();
        for (r, c) in self.0.into_values() {
            rows.extend(r);
            counters.add(&c);
        }
        (rows, counters)
    }
}

/// Per slot, its pieces: each index's entries keyed by enclosing scope; per set, the whole set's.
/// Each records the epoch it was built from and rebuilds once its source moved.
#[derive(Default)]
pub(crate) struct Index {
    pieces: FxHashMap<u32, (u64, Pieces)>,
    sets: FxHashMap<u32, (u64, SetCells)>,
    pub(crate) count: usize,
}

pub(crate) type SetCells = (Box<[OnceLock<SetIndex>]>, Box<[OnceLock<Tails>]>);

pub(crate) fn cells<T>(n: usize) -> Box<[OnceLock<T>]> {
    (0..n).map(|_| OnceLock::new()).collect()
}

impl Index {
    pub(crate) fn new(count: usize) -> Self {
        Index {
            count,
            ..Index::default()
        }
    }

    pub(crate) fn pieces(&self, s: u32) -> Option<&Pieces> {
        self.pieces.get(&s).map(|(_, p)| p)
    }

    pub(crate) fn set(&self, set: u32) -> Option<&SetCells> {
        self.sets.get(&set).map(|(_, c)| c)
    }

    pub(crate) fn take(&mut self, s: u32, epoch: u64) -> Pieces {
        match self.pieces.remove(&s) {
            Some((at, pieces)) if at == epoch => pieces,
            _ => cells(self.count),
        }
    }

    pub(crate) fn put(&mut self, s: u32, epoch: u64, pieces: Pieces) {
        self.pieces.insert(s, (epoch, pieces));
    }

    /// Brings the entries a node reads up to their sources' epochs.
    pub(crate) fn read(
        &mut self,
        slots: impl Iterator<Item = (u32, u64)>,
        sets: impl Iterator<Item = (u32, u64)>,
    ) {
        let count = self.count;
        for (s, epoch) in slots {
            let at = self
                .pieces
                .entry(s)
                .or_insert_with(|| (epoch, cells(count)));
            if at.0 != epoch {
                *at = (epoch, cells(count));
            }
        }
        for (set, epoch) in sets {
            let at = self
                .sets
                .entry(set)
                .or_insert_with(|| (epoch, (cells(count), cells(count))));
            if at.0 != epoch {
                *at = (epoch, (cells(count), cells(count)));
            }
        }
    }
}

/// An input's print as the client gave it, and with its grammar's guard variant mixed in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Prints {
    pub(crate) built: Fingerprint,
    pub(crate) raw: Fingerprint,
}

/// The inputs a session has seen by print, and the failures of those without a tree.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Inputs {
    #[rkyv(with = rkyv::with::AsVec)]
    pub(crate) seen: FxHashMap<String, Prints>,
    pub(crate) failures: Vec<Failure>,
    #[rkyv(with = rkyv::with::Skip)]
    pub(crate) pending: FxHashMap<String, Prints>,
}

impl Inputs {
    /// The inputs whose print moved and those gone; their failures and prints drop until they run again.
    pub(crate) fn diff(&mut self, now: &[(&str, Prints)]) -> (Vec<String>, Vec<String>) {
        let names: FxHashSet<&str> = now.iter().map(|(n, _)| *n).collect();
        let changed: Vec<String> = (now.iter())
            .filter(|(name, print)| self.seen.get(*name) != Some(print))
            .map(|(name, _)| name.to_string())
            .collect();
        let mut removed: Vec<String> = (self.seen.keys())
            .filter(|n| !names.contains(n.as_str()))
            .cloned()
            .collect();
        removed.sort_unstable();
        self.pending = (now.iter())
            .filter(|(name, print)| self.seen.get(*name) != Some(print))
            .map(|(name, print)| (name.to_string(), *print))
            .collect();
        let gone: FxHashSet<&String> = changed.iter().chain(&removed).collect();
        self.seen.retain(|name, _| !gone.contains(name));
        self.failures.retain(|f| !gone.contains(&f.name));
        (changed, removed)
    }

    /// Records a fresh input's print once it has a tree or a failure.
    pub(crate) fn seen(&mut self, name: &str) {
        if let Some(print) = self.pending.get(name).copied() {
            self.seen.insert(name.to_string(), print);
        }
    }

    pub(crate) fn fail(&mut self, failure: Failure) {
        self.seen(&failure.name);
        self.failures.push(failure);
    }

    pub(crate) fn fresh(&self, name: &str) -> bool {
        self.pending.contains_key(name)
    }
}
