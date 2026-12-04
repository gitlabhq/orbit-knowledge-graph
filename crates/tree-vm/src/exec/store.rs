use std::hash::Hash;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Grain {
    Whole,
    Part,
    Ends,
}

/// One read: a resource id, the grain it was read at, and where (a partition, a key hash, an edge end).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Read(u64);

const AT: u64 = (1 << 54) - 1;

impl Read {
    pub(crate) fn new(res: u8, grain: Grain, at: u64) -> Read {
        Read(u64::from(res) << 56 | (grain as u64) << 54 | at & AT)
    }

    pub(crate) fn part(res: u8, at: u32) -> Read {
        Read::new(res, Grain::Part, u64::from(at))
    }

    /// The partition a Part read names.
    pub(crate) fn part_of(self) -> Option<u32> {
        ((self.0 >> 54) & 3 == Grain::Part as u64).then_some((self.0 & AT) as u32)
    }

    fn res(self) -> u64 {
        self.0 >> 56
    }

    fn whole(self) -> bool {
        (self.0 >> 54) & 3 == Grain::Whole as u64
    }

    /// Whether a write `self` changed what `other` read.
    pub(crate) fn meets(self, other: Read) -> bool {
        self.res() == other.res() && (self.whole() || other.whole() || self.0 & AT == other.0 & AT)
    }
}

/// The kit's resource ids: a slot's trees as tagged and as shaped, the edge ends, a whole tree set,
/// and a module's state on a slot.
pub(crate) const TAG: u8 = 0;
pub(crate) const SHAPE: u8 = 1;
pub(crate) const ENDS: u8 = 2;
pub(crate) const SET: u8 = 3;
pub(crate) const STATE: u8 = 128;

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

/// Values bucketed by the reads they were built from; a write drops every bucket it meets, so a
/// present value is a valid one.
pub(crate) struct Store<K, V> {
    entries: FxHashMap<K, (u32, V)>,
    buckets: Vec<(Reads, Vec<K>)>,
    by: FxHashMap<Reads, u32>,
}

impl<K, V> Default for Store<K, V> {
    fn default() -> Self {
        Store {
            entries: FxHashMap::default(),
            buckets: Vec::new(),
            by: FxHashMap::default(),
        }
    }
}

impl<K: Hash + Eq + Clone, V> Store<K, V> {
    pub(crate) fn get(&self, k: &K) -> Option<(&Reads, &V)> {
        let (b, v) = self.entries.get(k)?;
        Some((&self.buckets[*b as usize].0, v))
    }

    pub(crate) fn get_mut(&mut self, k: &K) -> Option<&mut V> {
        self.entries.get_mut(k).map(|(_, v)| v)
    }

    pub(crate) fn put(&mut self, reads: &Reads, k: K, v: V) {
        let b = match self.by.get(reads) {
            Some(&b) => b,
            None => {
                self.buckets.push((reads.clone(), Vec::new()));
                let b = self.buckets.len() as u32 - 1;
                self.by.insert(reads.clone(), b);
                b
            }
        };
        self.buckets[b as usize].1.push(k.clone());
        self.entries.insert(k, (b, v));
    }

    /// Drops the values whose reads meet a write.
    pub(crate) fn drop(&mut self, delta: &[Read]) {
        for (b, (reads, keys)) in self.buckets.iter_mut().enumerate() {
            if keys.is_empty() || !reads.iter().any(|&r| delta.iter().any(|&d| d.meets(r))) {
                continue;
            }
            for k in keys.drain(..) {
                if self.entries.get(&k).is_some_and(|e| e.0 == b as u32) {
                    self.entries.remove(&k);
                }
            }
        }
    }

    /// Moves every value into another store under the reads it was built from.
    pub(crate) fn fold(&mut self, into: &mut Store<K, V>) {
        for (k, (b, v)) in self.entries.drain() {
            into.put(&self.buckets[b as usize].0, k, v);
        }
        self.buckets.clear();
        self.by.clear();
    }
}
