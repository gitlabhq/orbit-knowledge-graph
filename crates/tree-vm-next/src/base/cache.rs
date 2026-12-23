use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use parking_lot::RwLock;
use quick_cache::sync::Cache as QuickCache;
use quick_cache::{OptionsBuilder, Weighter};
use rustc_hash::{FxBuildHasher, FxHashMap};

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct CacheSnapshot {
    pub name: &'static str,
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub gated: u64,
    pub live_bytes: usize,
    pub budget_bytes: usize,
}

impl CacheSnapshot {
    pub fn delta(&self, before: &Self) -> Self {
        Self {
            name: self.name,
            hits: self.hits.saturating_sub(before.hits),
            misses: self.misses.saturating_sub(before.misses),
            inserts: self.inserts.saturating_sub(before.inserts),
            gated: self.gated.saturating_sub(before.gated),
            live_bytes: self.live_bytes,
            budget_bytes: self.budget_bytes,
        }
    }
}

type Entry<V> = (Arc<V>, usize);
type InnerCache<K, V> = QuickCache<K, Entry<V>, ByteWeighter, FxBuildHasher>;

#[derive(Clone, Default)]
struct ByteWeighter;

impl<K, V: ?Sized> Weighter<K, Entry<V>> for ByteWeighter {
    #[inline]
    fn weight(&self, _: &K, val: &Entry<V>) -> u64 {
        val.1 as u64
    }
}

pub struct Cache<K, V: ?Sized, const SHARDS: usize = 16> {
    clean: InnerCache<K, V>,
    dirty: RwLock<FxHashMap<K, Entry<V>>>,
    dirty_bytes: AtomicUsize,
    insert_count: AtomicU64,
    over_half: AtomicBool,
    stats: [AtomicU64; 3],
    profiling: AtomicBool,
    budget: usize,
}

impl<K: Copy + Eq + Hash, V: ?Sized, const SHARDS: usize> Cache<K, V, SHARDS> {
    fn make_clean(budget: usize) -> InnerCache<K, V> {
        let cap = (budget - budget % SHARDS).max(budget.min(SHARDS)).max(1) as u64;
        let opts = OptionsBuilder::new()
            .shards(SHARDS)
            .weight_capacity(cap)
            .estimated_items_capacity(SHARDS * 32)
            .ghost_allocation(0.25)
            .build()
            .expect("cache options");
        QuickCache::with_options(opts, ByteWeighter, FxBuildHasher, Default::default())
    }

    pub fn new(budget: usize) -> Self {
        Self {
            clean: Self::make_clean(budget),
            dirty: RwLock::default(),
            dirty_bytes: AtomicUsize::new(0),
            insert_count: AtomicU64::new(0),
            over_half: AtomicBool::new(false),
            stats: Default::default(),
            profiling: AtomicBool::new(false),
            budget,
        }
    }

    #[inline]
    fn bump(&self, stat: usize) {
        if self.profiling.load(Ordering::Relaxed) {
            self.stats[stat].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn set_profiling(&self, on: bool) {
        self.profiling.store(on, Ordering::Relaxed);
    }

    pub fn snapshot(&self, name: &'static str) -> CacheSnapshot {
        CacheSnapshot {
            name,
            hits: self.stats[0].load(Ordering::Relaxed),
            misses: self.stats[1].load(Ordering::Relaxed),
            inserts: self.stats[2].load(Ordering::Relaxed),
            gated: 0,
            live_bytes: self.bytes(),
            budget_bytes: self.budget,
        }
    }

    fn has_dirty(&self) -> bool {
        self.dirty_bytes.load(Ordering::Relaxed) != 0
    }

    pub fn contains(&self, key: K) -> bool {
        (self.has_dirty() && self.dirty.read().contains_key(&key)) || self.clean.contains_key(&key)
    }

    pub fn get(&self, key: K) -> Option<Arc<V>> {
        let hit = self
            .has_dirty()
            .then(|| self.dirty.read().get(&key).map(|(val, _)| Arc::clone(val)))
            .flatten()
            .or_else(|| self.clean.get(&key).map(|(val, _)| val));
        self.bump(usize::from(hit.is_none()));
        hit
    }

    pub fn insert_clean(&self, key: K, val: Arc<V>, bytes: usize) -> Arc<V> {
        let bytes = bytes.max(1);
        if self.budget == 0
            || bytes > self.budget
            || (self.has_dirty() && self.dirty.read().contains_key(&key))
        {
            return val;
        }
        self.clean.insert(key, (Arc::clone(&val), bytes));
        if !self.over_half.load(Ordering::Relaxed)
            && self.insert_count.fetch_add(1, Ordering::Relaxed) & 4095 == 4095
            && (self.clean.weight() as usize) >= self.budget / 2
        {
            self.over_half.store(true, Ordering::Relaxed);
        }
        self.bump(2);
        val
    }

    pub fn insert_dirty(&self, key: K, val: Arc<V>, bytes: usize, overwrite: bool) {
        let bytes = bytes.max(1);
        if !overwrite && self.clean.contains_key(&key) {
            return;
        }
        {
            let mut guard = self.dirty.write();
            if !overwrite && guard.contains_key(&key) {
                return;
            }
            let old = guard.insert(key, (val, bytes)).map_or(0, |(_, b)| b);
            self.dirty_bytes
                .fetch_add(bytes.wrapping_sub(old), Ordering::Relaxed);
        }
        if overwrite {
            self.clean.remove(&key);
        }
        self.bump(2);
    }

    pub fn remove(&mut self, key: K) {
        if let Some((_, bytes)) = self.dirty.get_mut().remove(&key) {
            *self.dirty_bytes.get_mut() -= bytes;
        }
        self.clean.remove(&key);
    }

    pub fn clear(&mut self) {
        if *self.dirty_bytes.get_mut() != 0 {
            *self.dirty.get_mut() = FxHashMap::default();
            *self.dirty_bytes.get_mut() = 0;
        }
        if self.clean.weight() > 1024 * 1024 {
            self.clean = Self::make_clean(self.budget);
        } else if self.clean.weight() > 0 {
            self.clean.clear();
        }
        *self.insert_count.get_mut() = 0;
        *self.over_half.get_mut() = false;
    }

    pub fn clear_clean(&self) {
        self.clean.clear();
        self.insert_count.store(0, Ordering::Relaxed);
        self.over_half.store(false, Ordering::Relaxed);
    }

    pub fn drain_dirty(&mut self, all_dirty: bool) -> Vec<(K, Arc<V>)> {
        if *self.dirty_bytes.get_mut() == 0 || (!all_dirty && self.bytes() <= self.budget) {
            return Vec::new();
        }
        let mut entries = Vec::new();
        for (key, (val, bytes)) in std::mem::take(self.dirty.get_mut()) {
            if !all_dirty && self.budget > 0 && bytes <= self.budget {
                self.clean.insert(key, (Arc::clone(&val), bytes));
            }
            entries.push((key, val));
        }
        *self.dirty_bytes.get_mut() = 0;
        entries
    }

    pub fn count(&self) -> usize {
        self.clean.len() + self.dirty.read().len()
    }

    #[inline]
    pub fn over_half_budget(&self) -> bool {
        self.over_half.load(Ordering::Relaxed)
    }

    pub fn bytes(&self) -> usize {
        self.clean.weight() as usize + self.dirty_bytes.load(Ordering::Relaxed)
    }
}
