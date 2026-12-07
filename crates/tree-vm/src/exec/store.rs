use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, OnceLock};

use std::collections::BTreeMap;

use hashbrown::HashTable;
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::res::{Entries, Of};
use crate::plan::Item;
use crate::program::host::Entry;
use crate::program::out;
use crate::sentinel::Stop;
use crate::tree::graph::{End, Graph};
use crate::tree::value::{Loc, Val, Vals};
use crate::tree::{Edge, GroupIds, NodeSpec};

/// One read: a resource, and where in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Read {
    pub(crate) res: u16,
    pub(crate) at: Pos,
}

/// All of a resource, the partition the reading item runs on, or one position (a slot, an edge end,
/// a round).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Pos {
    All,
    Own,
    Is(u64),
}

/// The kit's resources: a slot's trees as tagged and as shaped, the edge ends, the inputs, their
/// texts, the inputs parsed, failures, rows, memo rounds, a slot's presence, a node's calls, then per tree set its
/// trees and its shape,
/// per edge kind its edges, and per module its state.
pub(crate) const TAG: u16 = 0;
pub(crate) const SHAPE: u16 = 1;
pub(crate) const ENDS: u16 = 2;
pub(crate) const INPUTS: u16 = 3;
pub(crate) const TEXTS: u16 = 4;
pub(crate) const PARSED: u16 = 5;
pub(crate) const FAILURES: u16 = 6;
pub(crate) const ROWS: u16 = 7;
pub(crate) const ROUND: u16 = 8;
pub(crate) const SLOT: u16 = 9;
pub(crate) const NODE: u16 = 10;
pub(crate) const SET: u16 = 16;
pub(crate) const SHAPES: u16 = SET + 64;
pub(crate) const EDGES: u16 = SHAPES + 64;
const STATE: u16 = EDGES + 64;

impl Read {
    pub(crate) fn part(res: u16, at: u32) -> Read {
        Read {
            res,
            at: Pos::Is(u64::from(at)),
        }
    }

    pub(crate) fn whole(res: u16) -> Read {
        Read { res, at: Pos::All }
    }

    pub(crate) fn own(res: u16) -> Read {
        Read { res, at: Pos::Own }
    }

    pub(crate) fn end(e: End) -> Read {
        Read {
            res: ENDS,
            at: Pos::Is(FxBuildHasher.hash_one(e)),
        }
    }

    /// A whole tree set.
    pub(crate) fn set(set: u32) -> Read {
        assert!(set < 64, "a tree set id fits TreeSets");
        Read::whole(SET + set as u16)
    }

    /// A module's state on one slot.
    pub(crate) fn state(module: u8, slot: u32) -> Read {
        Read::part(STATE + u16::from(module), slot)
    }

    /// The memo round a read names.
    pub(crate) fn round(self) -> Option<u32> {
        match self.at {
            Pos::Is(at) if self.res == ROUND => Some(at as u32),
            _ => None,
        }
    }

    /// The tree set whose trees or shape it reads.
    pub(crate) fn tree_set(self) -> Option<u32> {
        (SET..EDGES)
            .contains(&self.res)
            .then(|| u32::from((self.res - SET) % 64))
    }

    pub(crate) fn meets(self, other: Read) -> bool {
        self.res == other.res
            && (self.at == Pos::All || other.at == Pos::All || self.at == other.at)
    }
}

/// A sorted set of reads.
pub(crate) type Reads = SmallVec<[Read; 4]>;

pub(crate) fn add(reads: &mut Reads, read: Read) {
    if let Err(at) = reads.binary_search(&read) {
        reads.insert(at, read);
    }
}

pub(crate) fn merge(reads: &mut Reads, more: &[Read]) {
    more.iter().for_each(|&r| add(reads, r));
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Call(u32, u8, Id<Entry>, SmallVec<[Val; 4]>),
    Index(Of, u32),
    Graph,
    Reader(Item),
    Order(u32),
    Scope(Loc),
    Groups(u32),
}

pub(crate) enum Value {
    Vals(Vals),
    Partial { vals: Vals, entered_again: bool },
    Index(Arc<Entries>),
    Graph(Arc<Graph>),
    Order(Arc<[Id<NodeSpec>]>),
    Scope(Option<Loc>),
    Groups(OnceLock<GroupIds>),
    None,
}

#[derive(Clone, Default)]
pub(crate) struct Effects {
    // TODO(rewrite): bytes
    pub(crate) edges: Vec<Edge>,
    pub(crate) cuts: Vec<Stop>,
}

impl Effects {
    pub(crate) fn len(&self) -> [usize; 3] {
        // TODO(rewrite): bytes length
        [0, self.edges.len(), self.cuts.len()]
    }

    pub(crate) fn since(&self, at: [usize; 3]) -> Effects {
        Effects {
            // TODO(rewrite): bytes since
            edges: self.edges[at[1]..].to_vec(),
            cuts: self.cuts[at[2]..].to_vec(),
        }
    }

    pub(crate) fn truncate(&mut self, at: [usize; 3]) {
        // TODO(rewrite): bytes truncate
        self.edges.truncate(at[1]);
        self.cuts.truncate(at[2]);
    }

    pub(crate) fn extend(&mut self, more: &Effects) {
        // TODO(rewrite): bytes extend
        self.edges.extend_from_slice(&more.edges);
        self.cuts.extend_from_slice(&more.cuts);
    }
}

pub(crate) struct Record {
    pub(crate) value: Value,
    pub(crate) reads: Reads,
    pub(crate) effects: Option<Box<Effects>>,
}

impl Record {
    pub(crate) fn new(value: Value, reads: Reads, effects: Effects) -> Record {
        let empty = effects.len() == [0; 3];
        Record {
            value,
            reads,
            effects: (!empty).then(|| Box::new(effects)),
        }
    }
}

#[derive(Default)]
pub(crate) struct Table {
    ids: HashTable<u32>,
    rows: Vec<Option<(Key, Record)>>,
    free: Vec<u32>,
    readers: BTreeMap<Read, Vec<u32>>,
}

impl Table {
    fn id(&self, k: &Key) -> Option<u32> {
        let rows = &self.rows;
        let same = |&id: &u32| rows[id as usize].as_ref().is_some_and(|(key, _)| key == k);
        self.ids.find(FxBuildHasher.hash_one(k), same).copied()
    }

    pub(crate) fn len(&self) -> usize {
        self.ids.len()
    }

    pub(crate) fn get(&self, k: &Key) -> Option<&Record> {
        self.id(k)
            .map(|id| &self.rows[id as usize].as_ref().expect("a live row").1)
    }

    pub(crate) fn get_mut(&mut self, k: &Key) -> Option<&mut Record> {
        let id = self.id(k)?;
        self.rows[id as usize].as_mut().map(|(_, row)| row)
    }

    pub(crate) fn put(&mut self, k: Key, row: Record) {
        let id = match self.id(&k) {
            Some(id) => id,
            None => {
                let id = self.free.pop().unwrap_or(self.rows.len() as u32);
                let rows = &self.rows;
                let hash = |&id: &u32| {
                    FxBuildHasher.hash_one(&rows[id as usize].as_ref().expect("a live row").0)
                };
                self.ids.insert_unique(FxBuildHasher.hash_one(&k), id, hash);
                id
            }
        };
        for &r in &row.reads {
            self.readers.entry(r).or_default().push(id);
        }
        match self.rows.get_mut(id as usize) {
            Some(slot) => *slot = Some((k, row)),
            None => self.rows.push(Some((k, row))),
        }
    }

    pub(crate) fn remove(&mut self, k: &Key) -> Option<Key> {
        let id = self.id(k)?;
        _ = (self.ids.find_entry(FxBuildHasher.hash_one(k), |&i| i == id)).map(|e| e.remove());
        self.free.push(id);
        self.rows[id as usize].take().map(|(k, _)| k)
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<Key> {
        let mut delta = delta.to_vec();
        delta.sort_unstable();
        delta.dedup();
        let mut met: Vec<Read> = Vec::new();
        for &d in &delta {
            match d.at {
                Pos::All => met.extend(
                    self.readers
                        .range(d..)
                        .map(|(r, _)| *r)
                        .take_while(|r| r.res == d.res),
                ),
                _ => met.extend([d, Read::whole(d.res)]),
            }
        }
        let mut gone = Vec::new();
        for r in met {
            for id in self.readers.remove(&r).into_iter().flatten() {
                let hit = (self.rows[id as usize].as_ref())
                    .filter(|(_, row)| row.reads.binary_search(&r).is_ok())
                    .map(|(k, _)| k.clone());
                if let Some(k) = hit {
                    gone.extend(self.remove(&k));
                }
            }
        }
        gone
    }

    fn into_rows(self) -> impl Iterator<Item = (Key, Record)> {
        self.rows.into_iter().flatten()
    }
}

pub(crate) struct Store<'a> {
    pool: &'a rayon::ThreadPool,
    sealed: Table,
    open: Box<[Mutex<Table>]>,
}

impl<'a> Store<'a> {
    pub(crate) fn new(pool: &'a rayon::ThreadPool) -> Self {
        let open = (0..=pool.current_num_threads())
            .map(|_| Mutex::default())
            .collect();
        Store {
            pool,
            sealed: Table::default(),
            open,
        }
    }

    fn own(&self) -> &Mutex<Table> {
        let last = self.open.len() - 1;
        &self.open[self.pool.current_thread_index().unwrap_or(last)]
    }

    pub(crate) fn get<T>(&self, k: &Key, f: impl FnOnce(&Record) -> T) -> Option<T> {
        let open = self.own().lock().expect("unpoisoned");
        open.get(k).or_else(|| self.sealed.get(k)).map(f)
    }

    pub(crate) fn put(&self, k: Key, row: Record) {
        self.open(|t| t.put(k, row));
    }

    /// Runs `f` on the calling thread's open table.
    pub(crate) fn open<T>(&self, f: impl FnOnce(&mut Table) -> T) -> T {
        f(&mut self.own().lock().expect("unpoisoned"))
    }

    /// Drops the calling thread's rows that read slot `s`: its trees, its shape, or a module's state on it.
    pub(crate) fn drop_slot(&self, s: u32, modules: usize) {
        let mut delta = vec![Read::part(TAG, s), Read::part(SHAPE, s)];
        delta.extend((0..modules).map(|m| Read::state(m as u8, s)));
        self.open(|t| t.drop(&delta));
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<Key> {
        self.seal();
        self.sealed.drop(delta)
    }

    pub(crate) fn seal(&mut self) {
        for open in self.open.iter_mut() {
            let mut open = std::mem::take(open.get_mut().expect("unpoisoned"));
            if open.len() > self.sealed.len() {
                std::mem::swap(&mut open, &mut self.sealed);
            }
            for (k, row) in open.into_rows() {
                if self.sealed.id(&k).is_none() {
                    self.sealed.put(k, row);
                }
            }
        }
    }
}
