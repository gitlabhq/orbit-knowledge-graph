use std::any::Any;
use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, OnceLock};

use rayon::prelude::*;
use rustc_hash::{FxBuildHasher, FxHashMap};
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
/// texts, the inputs parsed, failures, rows, memo rounds, a slot's presence, then per tree set its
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

    /// The slot a read of a slot's trees or state names.
    pub(crate) fn part_of(self) -> Option<u32> {
        match self.at {
            Pos::Is(at) if self.res <= SHAPE || self.res >= STATE => Some(at as u32),
            _ => None,
        }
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
    Edges(Item),
    State(u8),
    Order(u32),
    Scope(Loc),
    Groups(u32),
}

pub(crate) enum Value {
    Vals(Vals),
    Partial { vals: Vals, entered_again: bool },
    Index(Arc<Entries>),
    Graph(Arc<Graph>),
    State(Box<dyn Any + Send + Sync>),
    Order(Arc<[Id<NodeSpec>]>),
    Scope(Option<Loc>),
    Groups(OnceLock<GroupIds>),
    None,
}

#[derive(Clone, Default)]
pub(crate) struct Effects {
    pub(crate) rows: Vec<out::Row>,
    pub(crate) edges: Vec<Edge>,
    pub(crate) cuts: Vec<Stop>,
}

impl Effects {
    pub(crate) fn len(&self) -> [usize; 3] {
        [self.rows.len(), self.edges.len(), self.cuts.len()]
    }

    pub(crate) fn since(&self, at: [usize; 3]) -> Effects {
        Effects {
            rows: self.rows[at[0]..].to_vec(),
            edges: self.edges[at[1]..].to_vec(),
            cuts: self.cuts[at[2]..].to_vec(),
        }
    }

    pub(crate) fn truncate(&mut self, at: [usize; 3]) {
        self.rows.truncate(at[0]);
        self.edges.truncate(at[1]);
        self.cuts.truncate(at[2]);
    }

    pub(crate) fn extend(&mut self, more: &Effects) {
        self.rows.extend_from_slice(&more.rows);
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
    rows: FxHashMap<Key, Record>,
    readers: FxHashMap<Read, Vec<Key>>,
}

impl Table {
    pub(crate) fn get(&self, k: &Key) -> Option<&Record> {
        self.rows.get(k)
    }

    pub(crate) fn get_mut(&mut self, k: &Key) -> Option<&mut Record> {
        self.rows.get_mut(k)
    }

    pub(crate) fn put(&mut self, k: Key, row: Record) {
        for &r in &row.reads {
            self.readers.entry(r).or_default().push(k.clone());
        }
        self.rows.insert(k, row);
    }

    pub(crate) fn remove(&mut self, k: &Key) {
        self.rows.remove(k);
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<Key> {
        let mut delta = delta.to_vec();
        delta.sort_unstable();
        delta.dedup();
        let mut met: Vec<Read> = Vec::new();
        for &d in &delta {
            match d.at {
                Pos::All => met.extend(self.readers.keys().filter(|r| r.res == d.res)),
                _ => met.extend([d, Read::whole(d.res)]),
            }
        }
        let mut gone = Vec::new();
        for r in met {
            for k in self.readers.remove(&r).into_iter().flatten() {
                let hit = (self.rows.get(&k)).is_some_and(|row| {
                    row.reads.iter().any(|&r| delta.iter().any(|&d| d.meets(r)))
                });
                if hit {
                    self.rows.remove(&k);
                    gone.push(k);
                }
            }
        }
        gone
    }

    fn release(&mut self, released: &[Read]) {
        let gone: Vec<Key> = (released.iter())
            .filter_map(|r| self.readers.get(r))
            .flatten()
            .filter(|k| {
                (self.rows.get(k)).is_some_and(|row| {
                    (row.reads.iter()).all(|r| released.iter().any(|&d| d.meets(*r)))
                })
            })
            .cloned()
            .collect();
        for k in gone {
            self.rows.remove(&k);
        }
    }
}

pub(crate) struct Store<'a> {
    pool: &'a rayon::ThreadPool,
    segments: Box<[Segment]>,
}

#[derive(Default)]
struct Segment {
    sealed: Table,
    open: Mutex<Table>,
}

impl<'a> Store<'a> {
    pub(crate) fn new(pool: &'a rayon::ThreadPool) -> Self {
        let segments = (0..=pool.current_num_threads())
            .map(|_| Segment::default())
            .collect();
        Store { pool, segments }
    }

    fn own(&self) -> &Segment {
        let last = self.segments.len() - 1;
        &self.segments[self.pool.current_thread_index().unwrap_or(last)]
    }

    pub(crate) fn get<T>(&self, k: &Key, f: impl FnOnce(&Record) -> T) -> Option<T> {
        let open = self.own().open.lock().expect("unpoisoned");
        match open.get(k) {
            Some(row) => Some(f(row)),
            None => self.segments.iter().find_map(|s| s.sealed.get(k)).map(f),
        }
    }

    pub(crate) fn put(&self, k: Key, row: Record) {
        (self.own().open.lock().expect("unpoisoned")).put(k, row);
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<Key> {
        let segments = &mut self.segments;
        let gone = self.pool.install(|| {
            (segments.par_iter_mut())
                .flat_map_iter(|s| {
                    let mut gone = s.sealed.drop(delta);
                    gone.extend(s.open.get_mut().expect("unpoisoned").drop(delta));
                    gone
                })
                .collect()
        });
        self.seal();
        gone
    }

    pub(crate) fn release(&mut self, released: &[Read]) {
        let segments = &mut self.segments;
        self.pool.install(|| {
            segments.par_iter_mut().for_each(|s| {
                s.sealed.release(released);
                s.open.get_mut().expect("unpoisoned").release(released);
            })
        });
    }

    pub(crate) fn seal(&mut self) {
        let segments = &mut self.segments;
        self.pool.install(|| {
            segments.par_iter_mut().for_each(|s| {
                let open = std::mem::take(s.open.get_mut().expect("unpoisoned"));
                match s.sealed.rows.is_empty() {
                    true => s.sealed = open,
                    false => open
                        .rows
                        .into_iter()
                        .for_each(|(k, row)| s.sealed.put(k, row)),
                }
            })
        });
    }
}
