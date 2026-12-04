use std::hash::{BuildHasher, Hash};
use std::sync::Mutex;

use rustc_hash::{FxBuildHasher, FxHashMap};
use smallvec::SmallVec;

use crate::tree::graph::End;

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

/// Values under the reads they were built from; a write drops every value whose reads it meets, so
/// a present value is a valid one.
pub(crate) struct Store<K, V> {
    values: FxHashMap<K, (V, Reads)>,
    readers: FxHashMap<Read, Vec<K>>,
}

impl<K, V> Default for Store<K, V> {
    fn default() -> Self {
        Store {
            values: FxHashMap::default(),
            readers: FxHashMap::default(),
        }
    }
}

impl<K: Hash + Eq + Clone, V> Store<K, V> {
    pub(crate) fn get(&self, k: &K) -> Option<(&Reads, &V)> {
        self.values.get(k).map(|(v, reads)| (reads, v))
    }

    pub(crate) fn get_mut(&mut self, k: &K) -> Option<&mut V> {
        self.values.get_mut(k).map(|(v, _)| v)
    }

    pub(crate) fn put(&mut self, reads: &Reads, k: K, v: V) {
        for &r in reads {
            self.readers.entry(r).or_default().push(k.clone());
        }
        self.values.insert(k, (v, reads.clone()));
    }

    /// Drops the values whose reads meet a write, and returns their keys.
    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<K> {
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
                let hit = (self.values.get(&k)).is_some_and(|(_, reads)| {
                    reads.iter().any(|&r| delta.iter().any(|&d| d.meets(r)))
                });
                if hit {
                    self.values.remove(&k);
                    gone.push(k);
                }
            }
        }
        gone
    }

    /// Moves every value into another store under the reads it was built from.
    pub(crate) fn move_into(&mut self, into: &mut Store<K, V>) {
        for (k, (v, reads)) in self.values.drain() {
            into.put(&reads, k, v);
        }
        self.readers.clear();
    }
}

/// Values shared across a run: those published at the last barrier, and one segment per worker that
/// only that worker writes, so no write contends. A barrier drops what its writes met and moves the
/// segments into the published part.
pub(crate) struct Shared<K, V> {
    published: Store<K, V>,
    segments: Box<[Mutex<Store<K, V>>]>,
}

impl<K, V> Default for Shared<K, V> {
    fn default() -> Self {
        let segments = (0..=rayon::current_num_threads())
            .map(|_| Mutex::new(Store::default()))
            .collect();
        Shared {
            published: Store::default(),
            segments,
        }
    }
}

impl<K: Hash + Eq + Clone, V: Clone> Shared<K, V> {
    fn segment(&self) -> &Mutex<Store<K, V>> {
        let last = self.segments.len() - 1;
        &self.segments[rayon::current_thread_index().map_or(last, |i| i.min(last))]
    }

    pub(crate) fn get(&self, k: &K) -> Option<(Reads, V)> {
        let found = |(r, v): (&Reads, &V)| (r.clone(), v.clone());
        (self.published.get(k).map(found))
            .or_else(|| self.segment().lock().expect("unpoisoned").get(k).map(found))
    }

    pub(crate) fn put(&self, reads: &Reads, k: K, v: V) {
        self.segment().lock().expect("unpoisoned").put(reads, k, v);
    }

    pub(crate) fn publish(&mut self, reads: &Reads, k: K, v: V) {
        self.published.put(reads, k, v);
    }

    pub(crate) fn merge(&mut self, delta: &[Read]) {
        self.published.drop(delta);
        for segment in self.segments.iter_mut() {
            let segment = segment.get_mut().expect("unpoisoned");
            segment.drop(delta);
            segment.move_into(&mut self.published);
        }
    }
}
