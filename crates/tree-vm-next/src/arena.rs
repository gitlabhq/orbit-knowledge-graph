use std::hash::{BuildHasher, Hash};
use std::mem::size_of;
use std::sync::{Arc, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Span {
    pub start: u32,
    pub len: u32,
}

impl Span {
    pub const EMPTY: Self = Self { start: 0, len: 0 };
    #[inline]
    pub fn is_empty(self) -> bool {
        self.len == 0
    }
}

#[derive(Clone)]
pub struct Pool<T> {
    data: Vec<T>,
}

impl<T> Default for Pool<T> {
    fn default() -> Self {
        Self { data: Vec::new() }
    }
}

impl<T: Copy> Pool<T> {
    #[inline]
    pub fn push(&mut self, slice: &[T]) -> Span {
        if slice.is_empty() {
            return Span::EMPTY;
        }
        let start = u32::try_from(self.data.len()).expect("pool overflow");
        self.data.extend_from_slice(slice);
        Span {
            start,
            len: slice.len() as u32,
        }
    }

    #[inline]
    pub fn push_iter(&mut self, iter: impl IntoIterator<Item = T>) -> Span {
        let start = u32::try_from(self.data.len()).expect("pool overflow");
        self.data.extend(iter);
        let len = self.data.len() as u32 - start;
        if len == 0 {
            Span::EMPTY
        } else {
            Span { start, len }
        }
    }

    #[inline]
    pub fn get(&self, s: Span) -> &[T] {
        if s.len == 0 {
            &[]
        } else {
            &self.data[s.start as usize..(s.start + s.len) as usize]
        }
    }

    pub fn clear(&mut self) {
        self.data.clear();
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn bytes(&self) -> usize {
        self.data.capacity() * size_of::<T>()
    }
}

const CACHE_SHARDS: usize = 64;
type Shard<K, V> = RwLock<FxHashMap<K, Arc<V>>>;

pub struct ShardedCache<K, V> {
    shards: Arc<[Shard<K, V>; CACHE_SHARDS]>,
    cap: usize,
}

impl<K, V> Clone for ShardedCache<K, V> {
    fn clone(&self) -> Self {
        Self {
            shards: self.shards.clone(),
            cap: self.cap,
        }
    }
}

impl<K, V> Default for ShardedCache<K, V> {
    fn default() -> Self {
        Self::new(4_000)
    }
}

impl<K, V> ShardedCache<K, V> {
    pub fn new(cap: usize) -> Self {
        Self {
            shards: Arc::new(std::array::from_fn(|_| RwLock::default())),
            cap,
        }
    }

    pub fn entries(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.read().expect("cache").len())
            .sum()
    }

    pub fn bytes(&self, val_bytes: impl Fn(&V) -> usize) -> usize {
        self.shards
            .iter()
            .map(|s| {
                let g = s.read().expect("cache");
                g.capacity() * (size_of::<K>() + size_of::<Arc<V>>() + 1)
                    + g.values().map(|v| val_bytes(v)).sum::<usize>()
            })
            .sum()
    }
}

impl<K: Eq + Hash, V> ShardedCache<K, V> {
    fn shard(&self, k: &K) -> &RwLock<FxHashMap<K, Arc<V>>> {
        &self.shards[(FxBuildHasher.hash_one(k) as usize) & (CACHE_SHARDS - 1)]
    }

    pub fn get(&self, k: &K) -> Option<Arc<V>> {
        self.shard(k).read().expect("cache").get(k).cloned()
    }

    pub fn insert(&self, k: K, v: Arc<V>) {
        let mut g = self.shard(&k).write().expect("cache");
        if g.len() >= self.cap {
            g.clear();
        }
        g.insert(k, v);
    }
}

pub fn vec_bytes<T>(v: &[T]) -> usize {
    std::mem::size_of_val(v)
}

pub fn cap_bytes<T>(v: &Vec<T>) -> usize {
    v.capacity() * size_of::<T>()
}

pub fn map_bytes<K, V>(m: &FxHashMap<K, V>) -> usize {
    m.capacity() * (size_of::<K>() + size_of::<V>() + 1)
}
