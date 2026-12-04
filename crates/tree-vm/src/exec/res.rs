use std::collections::BTreeMap;
use std::sync::Arc;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::store::{Read, Reads, Store, TAG};
use crate::exec::{Failure, Fingerprint};
use crate::plan::At;
use crate::program::TreeSets;
use crate::program::out::Row;
use crate::tree::graph::{End, ends};
use crate::tree::symbols::{TreeSet, Vocab};
use crate::tree::value::Loc;
use crate::tree::{Edge, EdgeAttribute, Slot, Tree, settle_group};

/// The trees of every set at their permanent slot ids. A slot is settled, numbered for readers, or
/// open to structural writes.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Trees {
    pub(crate) slots: Vec<Option<Slot>>,
    pub(crate) input: Id<TreeSet>,
    /// The slots numbered for readers, a layout each slot's own writes drop.
    #[rkyv(with = rkyv::with::Skip)]
    settled: Store<u32, ()>,
    /// Slots out with the writer items that own them, until the last of them applies.
    #[rkyv(with = rkyv::with::Skip)]
    pub(crate) lent: std::sync::Mutex<BTreeMap<u32, Slot>>,
}

impl Trees {
    pub(crate) fn live(&self) -> impl Iterator<Item = (u32, &Slot)> {
        (self.slots.iter().enumerate()).filter_map(|(s, slot)| Some((s as u32, slot.as_ref()?)))
    }

    pub(crate) fn of(&self, sets: TreeSets) -> Vec<u32> {
        let lent = self.lent.lock().expect("lent slots");
        let mut of: Vec<u32> = (self.live().chain(lent.iter().map(|(&s, slot)| (s, slot))))
            .filter(|(_, slot)| sets.has(slot.set))
            .map(|(s, _)| s)
            .collect();
        of.sort_unstable();
        of
    }

    /// Lends slots to the items that write them.
    pub(crate) fn lend(&mut self, slots: &[u32]) {
        let lent = self.lent.get_mut().expect("lent slots");
        for &s in slots {
            if let Some(slot) = self.slots[s as usize].take() {
                lent.insert(s, slot);
            }
        }
    }

    /// Puts a slot back after a write, so readers number it again.
    pub(crate) fn wrote(&mut self, s: u32, slot: Slot) {
        self.settled.drop(&[Read::part(TAG, s)]);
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
        self.settled.drop(&[Read::part(TAG, s)]);
        self.slots.get_mut(s as usize)?.take()
    }

    /// Opens slots' trees to structural writes, then numbers the other slots of the read sets for
    /// readers; an input's group first orders its mounted trees. A settled tree keeps its numbers.
    pub(crate) fn ready(&mut self, open: &[u32], read: TreeSets, vocab: Vocab<'_>) {
        for &s in open {
            let settled = self.settled.get(&s).is_some();
            self.settled.drop(&[Read::part(TAG, s)]);
            if settled && let Some(slot) = &mut self.slots[s as usize] {
                slot.trees.iter_mut().for_each(Tree::reopen);
            }
        }
        let todo: Vec<u32> = (self.of(read).into_iter())
            .filter(|s| !open.contains(s) && self.settled.get(s).is_none())
            .collect();
        let input = self.input;
        let mut held: Vec<(u32, Slot)> = (todo.iter())
            .filter_map(|&s| Some((s, self.slots[s as usize].take()?)))
            .collect();
        held.par_iter_mut()
            .for_each(|(_, slot)| settle(slot, input, vocab));
        for (s, slot) in held {
            self.slots[s as usize] = Some(slot);
            self.settled
                .put(&Reads::from_slice(&[Read::part(TAG, s)]), s, ());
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

/// Who contributed an edge: `(false, slot, node)` before the sets settle, kept across runs, or
/// `(true, node, slot)` after, which each run recomputes.
pub(crate) type Owner = (bool, u32, u32);

/// Edges as each owner's contribution plus a count per edge; set semantics live here only.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Edges {
    by_owner: BTreeMap<Owner, Vec<Edge>>,
    #[rkyv(with = rkyv::with::Skip)]
    count: FxHashMap<Edge, u32>,
    /// The edges whose count crossed zero since the last `changed`, and whether they were present then.
    #[rkyv(with = rkyv::with::Skip)]
    touched: FxHashMap<Edge, bool>,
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

    /// Replaces an owner's contribution.
    pub(crate) fn set(&mut self, owner: Owner, mut edges: Vec<Edge>) {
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
        if !edges.is_empty() {
            self.by_owner.insert(owner, edges);
        }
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
    pub(crate) fn drop_where(&mut self, gone: impl Fn(Owner) -> bool) {
        self.by_owner.retain(|&owner, _| !gone(owner));
        self.touched.clear();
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

/// What an index's entries cover: one slot's trees, or every slot of a set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Of {
    Slot(u32),
    Set(u32),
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

/// Index entries, built at the barrier before their readers and published read-only.
#[derive(Default)]
pub(crate) struct Index(Store<IndexKey, Arc<Entries>>);

impl Index {
    pub(crate) fn get(&self, key: &IndexKey) -> Option<(Reads, Arc<Entries>)> {
        self.0.get(key).map(|(r, e)| (r.clone(), e.clone()))
    }

    pub(crate) fn put(&mut self, reads: &Reads, key: IndexKey, entries: Entries) {
        self.0.put(reads, key, Arc::new(entries));
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) {
        self.0.drop(delta);
    }
}
