use std::hash::{BuildHasher, Hash};
use std::sync::Mutex;

use rustc_hash::{FxBuildHasher, FxHashMap};
use smallvec::SmallVec;

use crate::tree::graph::End;

/// One read: a resource, and where in it (a partition, an edge end), or none for all of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Read {
    res: u8,
    at: Option<u64>,
}

/// The kit's resource ids: a slot's trees as tagged and as shaped, the edge ends, a whole tree set,
/// and a module's state on a slot.
pub(crate) const TAG: u8 = 0;
pub(crate) const SHAPE: u8 = 1;
pub(crate) const ENDS: u8 = 2;
const SET: u8 = 3;
const STATE: u8 = 128;
pub(crate) const ROUND: u8 = 127;

impl Read {
    pub(crate) fn part(res: u8, at: u32) -> Read {
        Read {
            res,
            at: Some(u64::from(at)),
        }
    }

    pub(crate) fn whole(res: u8) -> Read {
        Read { res, at: None }
    }

    pub(crate) fn end(e: End) -> Read {
        Read {
            res: ENDS,
            at: Some(FxBuildHasher.hash_one(e)),
        }
    }

    /// A whole tree set; sets fit in 64 ids, so set ids stay below the module states.
    pub(crate) fn set(set: u32) -> Read {
        assert!(set < 64, "a tree set id fits TreeSets");
        Read::whole(SET + set as u8)
    }

    /// A module's state on one slot.
    pub(crate) fn state(module: u8, slot: u32) -> Read {
        let res = STATE
            .checked_add(module)
            .expect("at most 128 module states");
        Read::part(res, slot)
    }

    /// The slot a read of a slot's trees or state names.
    pub(crate) fn part_of(self) -> Option<u32> {
        self.at.filter(|_| self.res != ENDS).map(|at| at as u32)
    }

    /// The memo round a read names.
    pub(crate) fn round(self) -> Option<u32> {
        self.at.filter(|_| self.res == ROUND).map(|at| at as u32)
    }

    fn meets(self, other: Read) -> bool {
        self.res == other.res && (self.at.is_none() || other.at.is_none() || self.at == other.at)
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
                Some(_) => met.extend([d, Read::whole(d.res)]),
                None => met.extend(self.readers.keys().filter(|r| r.res == d.res)),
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
