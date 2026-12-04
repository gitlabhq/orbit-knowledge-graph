use std::collections::BTreeMap;
use std::sync::Arc;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::store::{Read, Reads, SLOT, Shared, Store, add};
use crate::exec::{Failure, Fingerprint};
use crate::plan::Item;
use crate::program::out::Row;
use crate::tree::graph::{End, ends};
use crate::tree::symbols::{TreeSet, Vocab};
use crate::tree::value::Loc;
use crate::tree::view::split;
use crate::tree::{Edge, EdgeAttribute, Slot, Tree, settle_group};

/// The trees of every set at their permanent slot ids. A slot is settled, numbered for readers, or
/// open to structural writes.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Trees {
    pub(crate) slots: Vec<Option<Slot>>,
    pub(crate) input: Id<TreeSet>,
    /// The slots numbered for readers, a layout each slot's own writes drop.
    #[rkyv(with = rkyv::with::Skip)]
    settled: FxHashSet<u32>,
}

impl Trees {
    pub(crate) fn live(&self) -> impl Iterator<Item = (u32, &Slot)> {
        (self.slots.iter().enumerate()).filter_map(|(s, slot)| Some((s as u32, slot.as_ref()?)))
    }

    /// The live slots a read of a tree set covers.
    pub(crate) fn members(&self, read: Read) -> impl Iterator<Item = u32> {
        (self.live())
            .filter(move |(_, slot)| read.tree_set() == Some(slot.set.get()))
            .map(|(s, _)| s)
    }

    /// Puts a slot back after a write, so readers number it again.
    pub(crate) fn wrote(&mut self, s: u32, slot: Slot) {
        self.settled.remove(&s);
        self.slots[s as usize] = Some(slot);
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
        self.wrote(s as u32, slot);
        s as u32
    }

    pub(crate) fn drop(&mut self, s: u32) -> Option<Slot> {
        self.settled.remove(&s);
        self.slots.get_mut(s as usize)?.take()
    }

    /// Numbers the unsettled slots of the read sets for readers; an input's group first orders its
    /// mounted trees.
    pub(crate) fn ready(&mut self, mut todo: Vec<u32>, vocab: Vocab<'_>) {
        todo.retain(|s| !self.settled.contains(s));
        let input = self.input;
        let mut held: Vec<(u32, Slot)> = (todo.iter())
            .filter_map(|&s| Some((s, self.slots[s as usize].take()?)))
            .collect();
        held.par_iter_mut()
            .for_each(|(_, slot)| settle(slot, input, vocab));
        for (s, slot) in held {
            self.slots[s as usize] = Some(slot);
            self.settled.insert(s);
        }
    }
}

/// Numbers a slot's trees for readers; an input's group first orders its mounted trees.
pub(crate) fn settle(slot: &mut Slot, input: Id<TreeSet>, vocab: Vocab<'_>) {
    match slot.set == input {
        true => settle_group(slot, vocab),
        false => slot.trees.iter_mut().for_each(Tree::settle),
    }
}

/// Edges as each owner's contribution plus a count per edge; set semantics live here only.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Edges {
    by_owner: BTreeMap<Item, Vec<Edge>>,
    #[rkyv(with = rkyv::with::Skip)]
    count: FxHashMap<Edge, u32>,
    /// The edges whose count crossed zero since the last `changed`, and whether they were present then.
    #[rkyv(with = rkyv::with::Skip)]
    touched: FxHashMap<Edge, bool>,
    #[rkyv(with = rkyv::with::Skip)]
    readers: Store<Item, ()>,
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
        self.readers = Store::default();
        for (&owner, edges) in &self.by_owner {
            for e in edges {
                *self.count.entry(*e).or_default() += 1;
            }
            self.readers.put(&slots(edges), owner, ());
        }
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) {
        for owner in self.readers.drop(delta) {
            self.set(owner, Vec::new());
        }
    }

    /// Replaces an owner's contribution; returns the slots its edges end in, as reads.
    pub(crate) fn set(&mut self, owner: Item, mut edges: Vec<Edge>) -> Reads {
        let mut seen = FxHashSet::default();
        edges.retain(|e| seen.insert(*e));
        let old = self.by_owner.remove(&owner).unwrap_or_default();
        let kept: FxHashSet<Edge> = old.iter().copied().collect();
        for e in old.iter().filter(|e| !seen.contains(e)) {
            let n = self.count.get_mut(e).expect("a counted edge");
            *n -= 1;
            if *n == 0 {
                self.count.remove(e);
                self.touched.entry(*e).or_insert(true);
            }
        }
        for e in edges.iter().filter(|e| !kept.contains(e)) {
            let n = self.count.entry(*e).or_default();
            *n += 1;
            if *n == 1 {
                self.touched.entry(*e).or_insert(false);
            }
        }
        let reads = slots(&edges);
        self.readers.put(&reads, owner, ());
        if !edges.is_empty() {
            self.by_owner.insert(owner, edges);
        }
        reads
    }

    /// The ends of the edges that came or went since the last call, in order.
    pub(crate) fn changed(&mut self, attributes: &[EdgeAttribute]) -> Vec<End> {
        let mut out: Vec<End> = (self.touched.drain())
            .filter(|(e, was)| self.count.contains_key(e) != *was)
            .flat_map(|(e, _)| ends(attributes, &e).collect::<Vec<_>>())
            .collect();
        out.sort_unstable_by_key(|&(k, t, n)| (k.0, t, n));
        out.dedup();
        out
    }

    /// Drops the contributions this run recomputes and those of slots that left.
    pub(crate) fn drop_where(&mut self, gone: impl Fn(Item) -> bool) {
        self.by_owner.retain(|&owner, _| !gone(owner));
        self.touched.clear();
        self.recount();
    }
}

fn slots(edges: &[Edge]) -> Reads {
    let mut reads = Reads::new();
    for e in edges {
        add(&mut reads, Read::part(SLOT, split(e.from_tree).0));
        add(&mut reads, Read::part(SLOT, split(e.to_tree).0));
    }
    reads
}

/// Rows as each partition's contribution, so a re-run replaces what it wrote.
#[derive(Default)]
pub(crate) struct Rows(BTreeMap<Item, Vec<Row>>);

impl Rows {
    pub(crate) fn set(&mut self, owner: Item, rows: Vec<Row>) {
        self.0.insert(owner, rows);
    }

    pub(crate) fn take(self) -> Vec<Row> {
        self.0.into_values().flatten().collect()
    }
}

/// What an index's entries cover: one slot's trees, or every slot of a set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Of {
    Set(u32),
    Slot(u32),
}

impl Of {
    pub(crate) fn id(self) -> u32 {
        match self {
            Of::Slot(s) | Of::Set(s) => s,
        }
    }
}

/// An index's entries: per anchor and key, the nodes its rules matched. A slot's anchors are each
/// match's enclosing scope and `WHOLE`; a set's are `WHOLE` only.
pub(crate) type Entries = FxHashMap<(Loc, u32), Vec<Loc>>;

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

pub(crate) type IndexKey = (Of, u32);

/// Index entries: a set's built at the barrier before its readers, a slot's by its first reader.
pub(crate) type Index = Shared<IndexKey, Arc<Entries>>;
