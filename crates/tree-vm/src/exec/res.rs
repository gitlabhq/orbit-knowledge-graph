use std::collections::BTreeMap;
use std::hash::Hash;
use std::sync::{Arc, OnceLock, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::{Failure, Fingerprint};
use crate::observe::Event;
use crate::plan::{At, Res};
use crate::program::TreeSets;
use crate::program::out::Row;
use crate::tree::graph::{End, ends};
use crate::tree::symbols::{TreeSet, Vocab};
use crate::tree::value::Loc;
use crate::tree::{Edge, EdgeAttribute, Slot, Tree, settle_group};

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

    pub(crate) fn slot(&self, s: u32) -> u64 {
        self.0.get(&(SLOT | u64::from(s))).copied().unwrap_or(0)
    }

    pub(crate) fn wrote(&mut self, s: u32) {
        *self.0.entry(SLOT | u64::from(s)).or_default() += 1;
    }
}

const SLOT: u64 = 1 << 40;

/// The trees of every set at their permanent slot ids. A slot is settled, numbered for readers, or
/// open to structural writes.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Trees {
    pub(crate) slots: Vec<Option<Slot>>,
    pub(crate) input: Id<TreeSet>,
    #[rkyv(with = rkyv::with::Skip)]
    settled: FxHashSet<u32>,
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

    pub(crate) fn wrote(&mut self, s: u32, epochs: &mut Epochs) {
        epochs.wrote(s);
        self.settled.remove(&s);
    }

    /// Puts a slot at the lowest free id, then past the end.
    pub(crate) fn place(&mut self, slot: Slot, epochs: &mut Epochs) -> u32 {
        let s = match self.slots.iter().position(Option::is_none) {
            Some(s) => s,
            None => {
                self.slots.push(None);
                self.slots.len() - 1
            }
        };
        self.slots[s] = Some(slot);
        self.wrote(s as u32, epochs);
        s as u32
    }

    pub(crate) fn drop(&mut self, s: u32, epochs: &mut Epochs) -> Option<Slot> {
        self.wrote(s, epochs);
        self.slots.get_mut(s as usize)?.take()
    }

    /// Opens slots' trees to structural writes, then numbers the other slots of the read sets for
    /// readers; an input's group first orders its mounted trees. A settled tree keeps its numbers.
    pub(crate) fn ready(&mut self, open: &[u32], read: TreeSets, vocab: Vocab<'_>) {
        for &s in open {
            if self.settled.remove(&s)
                && let Some(slot) = &mut self.slots[s as usize]
            {
                slot.trees.iter_mut().for_each(Tree::reopen);
            }
        }
        let todo: Vec<u32> = (self.of(read))
            .filter(|s| !open.contains(s) && !self.settled.contains(s))
            .collect();
        let input = self.input;
        let mut held: Vec<(u32, Slot)> = (todo.iter())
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
    #[rkyv(with = rkyv::with::Skip)]
    readers: FxHashMap<End, FxHashSet<Owner>>,
    /// The ends the open batch changed: its partitions all read the edges from before the batch.
    #[rkyv(with = rkyv::with::Skip)]
    batch: FxHashSet<End>,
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

    pub(crate) fn begin_batch(&mut self) {
        self.batch.clear();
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
        self.batch.extend(changed.iter().copied());
        let stale = owner.0 && reads.iter().any(|end| self.batch.contains(end));
        for end in self.reads.remove(&owner).unwrap_or_default() {
            if let Some(owners) = self.readers.get_mut(&end) {
                owners.remove(&owner);
            }
        }
        for &end in &reads {
            self.readers.entry(end).or_default().insert(owner);
        }
        self.reads.insert(owner, reads);
        if changed.is_empty() && !stale {
            return None;
        }
        let stale = stale.then_some((owner.1, owner.2));
        let readers = (changed.iter())
            .filter_map(|end| self.readers.get(end))
            .flatten()
            .filter(|(after, ..)| *after)
            .map(|&(_, node, part)| (node, part))
            .collect::<FxHashSet<_>>()
            .into_iter()
            .chain(stale)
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
        self.readers.clear();
        self.recount();
    }
}

/// Rows as each partition's contribution, so a re-run replaces what it wrote.
#[derive(Default)]
pub(crate) struct Rows(BTreeMap<(At, u32), Vec<Row>>);

impl Rows {
    pub(crate) fn set(&mut self, owner: (At, u32), rows: Vec<Row>) {
        self.0.insert(owner, rows);
    }

    pub(crate) fn take(self) -> Vec<Row> {
        self.0.into_values().flatten().collect()
    }
}

/// One resource kind's instances by partition, each stamped with the epoch it was built at; a read
/// at another epoch finds none.
pub(crate) struct Keyed<K, T>(FxHashMap<K, (u64, T)>);

impl<K, T> Default for Keyed<K, T> {
    fn default() -> Self {
        Keyed(FxHashMap::default())
    }
}

impl<K: Hash + Eq, T> Keyed<K, T> {
    pub(crate) fn get(&self, part: &K, epoch: u64) -> Option<&T> {
        (self.0.get(part)).and_then(|(at, v)| (*at == epoch).then_some(v))
    }

    pub(crate) fn get_mut(&mut self, part: &K, epoch: u64) -> Option<&mut T> {
        (self.0.get_mut(part)).and_then(|(at, v)| (*at == epoch).then_some(v))
    }

    pub(crate) fn set(&mut self, part: K, epoch: u64, value: T) {
        self.0.insert(part, (epoch, value));
    }

    pub(crate) fn drop(&mut self, part: &K) -> Option<T> {
        self.0.remove(part).map(|(_, v)| v)
    }
}

/// Shared instances derived from a source by partition: each is built once per source epoch, by its
/// first reader, and lives until its last reader releases it.
pub(crate) struct Derived<K, T>(RwLock<FxHashMap<K, (u64, Got<T>)>>);

pub(crate) type Got<T> = Arc<OnceLock<T>>;

impl<K, T> Default for Derived<K, T> {
    fn default() -> Self {
        Derived(RwLock::default())
    }
}

impl<K: Hash + Eq + Copy, T> Derived<K, T> {
    /// `of` names the source and the partition for the observer.
    pub(crate) fn get(
        &self,
        part: K,
        epoch: u64,
        (res, id): (Res, u32),
        on: &dyn Fn(Event<'_>),
        build: impl FnOnce() -> T,
    ) -> Got<T> {
        let fresh = |e: &(u64, Got<T>)| (e.0 == epoch).then(|| e.1.clone());
        let found = (self.0.read().expect("unpoisoned").get(&part)).and_then(fresh);
        let cell = found.unwrap_or_else(|| {
            let mut map = self.0.write().expect("unpoisoned");
            let old = map.get(&part).map(|e| e.0);
            if old != Some(epoch) {
                let why = old.map(|_| res);
                on(Event::Built { res, part: id, why });
                map.insert(part, (epoch, Got::default()));
            }
            map[&part].1.clone()
        });
        cell.get_or_init(build);
        cell
    }

    /// Drops the entries `gone` names a partition for.
    pub(crate) fn release(
        &mut self,
        res: Res,
        gone: impl Fn(&K) -> Option<u32>,
        bytes: impl Fn(&T) -> usize,
        on: &dyn Fn(Event<'_>),
    ) {
        self.0.get_mut().expect("unpoisoned").retain(|k, (_, v)| {
            let Some(part) = gone(k) else { return true };
            let bytes = v.get().map_or(0, &bytes);
            on(Event::Released { res, part, bytes });
            false
        });
    }
}

/// What an index's entries cover: one slot's trees, or every slot of a set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Of {
    Slot(u32),
    Set(u32),
}

/// An index's entries: per anchor and key, the nodes its rules matched. A slot's anchors are each
/// match's enclosing scope and `WHOLE`; a set's are `WHOLE` only.
pub(crate) type Entries = FxHashMap<(Loc, u32), Vec<Loc>>;
pub(crate) type Index = Derived<(Of, u32), Entries>;

pub(crate) const WHOLE: Loc = Loc {
    ti: Id::new(crate::program::out::WHOLE),
    node: Id::new(crate::program::out::WHOLE),
};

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
