use std::hash::Hash;
use std::sync::Mutex;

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

    /// A whole tree set; sets fit in 64 ids, so set ids stay below the module states.
    pub(crate) fn set(set: u32) -> Read {
        assert!(set < 64, "a tree set id fits TreeSets");
        Read::new(SET + set as u8, Grain::Whole, 0)
    }

    /// A module's state on one slot.
    pub(crate) fn state(module: u8, slot: u32) -> Read {
        Read::part(
            STATE
                .checked_add(module)
                .expect("at most 128 module states"),
            slot,
        )
    }

    /// The partition a Part read names.
    pub(crate) fn part_of(self) -> Option<u32> {
        ((self.0 >> 54) & 3 == Grain::Part as u64).then_some((self.0 & AT) as u32)
    }

    fn res(self) -> u64 {
        self.0 >> 56
    }

    /// Stands for every read of the resource, at any grain.
    fn any(self) -> Read {
        Read(self.res() << 56 | 3 << 54)
    }

    fn whole(self) -> bool {
        (self.0 >> 54) & 3 == Grain::Whole as u64
    }
}

/// The kit's resource ids: a slot's trees as tagged and as shaped, the edge ends, a whole tree set,
/// and a module's state on a slot.
pub(crate) const TAG: u8 = 0;
pub(crate) const SHAPE: u8 = 1;
pub(crate) const ENDS: u8 = 2;
const SET: u8 = 3;
const STATE: u8 = 128;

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
/// present value is a valid one. Buckets are found by each read they hold, and by resource for a
/// whole write.
pub(crate) struct Store<K, V> {
    entries: FxHashMap<K, (u32, V)>,
    buckets: Vec<(Reads, Vec<K>)>,
    by: FxHashMap<Reads, u32>,
    readers: FxHashMap<Read, Vec<u32>>,
}

impl<K, V> Default for Store<K, V> {
    fn default() -> Self {
        Store {
            entries: FxHashMap::default(),
            buckets: Vec::new(),
            by: FxHashMap::default(),
            readers: FxHashMap::default(),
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
                let b = self.buckets.len() as u32;
                self.buckets.push((reads.clone(), Vec::new()));
                self.by.insert(reads.clone(), b);
                for &r in reads {
                    self.readers.entry(r).or_default().push(b);
                    self.readers.entry(r.any()).or_default().push(b);
                }
                b
            }
        };
        self.buckets[b as usize].1.push(k.clone());
        self.entries.insert(k, (b, v));
    }

    /// Drops the values whose reads meet a write, and returns their keys.
    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<K> {
        let mut gone = Vec::new();
        for &d in delta {
            let whole = Read::new(d.res() as u8, Grain::Whole, 0);
            let keys = match d.whole() {
                true => vec![d.any()],
                false => vec![d, whole],
            };
            for key in keys {
                for &b in self.readers.get(&key).into_iter().flatten() {
                    for k in self.buckets[b as usize].1.drain(..) {
                        if self.entries.get(&k).is_some_and(|e| e.0 == b) {
                            self.entries.remove(&k);
                            gone.push(k);
                        }
                    }
                }
            }
        }
        gone
    }

    /// Moves every value into another store under the reads it was built from.
    pub(crate) fn move_into(&mut self, into: &mut Store<K, V>) {
        for (k, (b, v)) in self.entries.drain() {
            into.put(&self.buckets[b as usize].0, k, v);
        }
        self.buckets.clear();
        self.by.clear();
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
