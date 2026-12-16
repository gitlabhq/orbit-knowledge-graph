use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap};

const CACHE_SHARDS: usize = 16;

struct CacheEntry<V: ?Sized> {
    val: Arc<V>,
    bytes: usize,
    visited: AtomicBool,
    dirty: bool,
}

struct CacheShard<K, V: ?Sized> {
    entries: FxHashMap<K, CacheEntry<V>>,
    bytes: usize,
    dirty_bytes: usize,
}

impl<K, V: ?Sized> Default for CacheShard<K, V> {
    fn default() -> Self {
        Self {
            entries: FxHashMap::default(),
            bytes: 0,
            dirty_bytes: 0,
        }
    }
}

impl<K: Copy + Eq + Hash, V: ?Sized> CacheShard<K, V> {
    fn insert(&mut self, key: K, val: Arc<V>, bytes: usize, dirty: bool) {
        let entry = CacheEntry {
            val,
            bytes,
            visited: AtomicBool::new(false),
            dirty,
        };
        if let Some(old) = self.entries.insert(key, entry) {
            self.bytes -= old.bytes;
            self.dirty_bytes -= usize::from(old.dirty) * old.bytes;
        }
        self.bytes += bytes;
        self.dirty_bytes += usize::from(dirty) * bytes;
    }

    fn evict_to(&mut self, limit: usize, allow_dirty: bool, spilled: &mut Vec<(K, Arc<V>)>) {
        for pass in 0..2 {
            if self.bytes <= limit {
                return;
            }
            self.entries.retain(|&key, entry| {
                if self.bytes <= limit || (!allow_dirty && entry.dirty) {
                    return true;
                }
                if pass == 0 && entry.visited.swap(false, Ordering::Relaxed) {
                    return true;
                }
                self.bytes -= entry.bytes;
                if entry.dirty {
                    self.dirty_bytes -= entry.bytes;
                    spilled.push((key, Arc::clone(&entry.val)));
                }
                false
            });
        }
    }
}

pub struct Cache<K, V: ?Sized, const SHARDS: usize = CACHE_SHARDS> {
    shards: Box<[RwLock<CacheShard<K, V>>]>,
    budget: usize,
    shard_budget: usize,
    total_bytes: AtomicUsize,
}

impl<K: Copy + Eq + Hash, V: ?Sized, const SHARDS: usize> Cache<K, V, SHARDS> {
    pub fn new(budget: usize) -> Self {
        debug_assert!(SHARDS.is_power_of_two());
        Self {
            shards: (0..SHARDS).map(|_| RwLock::default()).collect(),
            budget,
            shard_budget: budget / SHARDS,
            total_bytes: AtomicUsize::new(0),
        }
    }

    fn slot(key: &K) -> usize {
        (FxBuildHasher.hash_one(key) as usize) & (SHARDS - 1)
    }

    fn adjust(&self, before: usize, after: usize) {
        if after > before {
            self.total_bytes
                .fetch_add(after - before, Ordering::Relaxed);
        } else if before > after {
            self.total_bytes
                .fetch_sub(before - after, Ordering::Relaxed);
        }
    }

    pub fn contains(&self, key: K) -> bool {
        self.total_bytes.load(Ordering::Relaxed) != 0 && {
            let guard = self.shards[Self::slot(&key)].read().expect("cache");
            guard.entries.get(&key).is_some_and(|entry| {
                if !entry.visited.load(Ordering::Relaxed) {
                    entry.visited.store(true, Ordering::Relaxed);
                }
                true
            })
        }
    }

    pub fn get(&self, key: K) -> Option<Arc<V>> {
        if self.total_bytes.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let guard = self.shards[Self::slot(&key)].read().expect("cache");
        let entry = guard.entries.get(&key)?;
        if !entry.visited.load(Ordering::Relaxed) {
            entry.visited.store(true, Ordering::Relaxed);
        }
        Some(Arc::clone(&entry.val))
    }

    pub fn insert_clean(&self, key: K, val: Arc<V>, bytes: usize) -> Arc<V> {
        let bytes = bytes.max(1);
        if self.budget == 0 || bytes > self.budget {
            return val;
        }
        if bytes > self.shard_budget
            && self.total_bytes.load(Ordering::Relaxed) + bytes > self.budget
        {
            return val;
        }
        let mut guard = self.shards[Self::slot(&key)].write().expect("cache");
        let old_bytes = match guard.entries.get(&key) {
            Some(old) if old.dirty => return val,
            Some(old) => old.bytes,
            None => 0,
        };
        let before = guard.bytes;
        if guard.bytes - old_bytes + bytes > self.shard_budget {
            if guard.dirty_bytes + bytes > self.shard_budget.max(bytes) {
                return val;
            }
            let target = (self.shard_budget * 3 / 4).min(self.shard_budget.saturating_sub(bytes));
            guard.evict_to(target, false, &mut Vec::new());
        }
        guard.insert(key, Arc::clone(&val), bytes, false);
        self.adjust(before, guard.bytes);
        val
    }

    pub fn insert_dirty(&self, key: K, val: Arc<V>, bytes: usize, overwrite: bool) {
        let bytes = bytes.max(1);
        let mut guard = self.shards[Self::slot(&key)].write().expect("cache");
        if !overwrite && guard.entries.contains_key(&key) {
            return;
        }
        let before = guard.bytes;
        guard.insert(key, val, bytes, true);
        self.adjust(before, guard.bytes);
    }

    pub fn remove(&mut self, key: K) {
        let shard = self.shards[Self::slot(&key)].get_mut().expect("cache");
        if let Some(old) = shard.entries.remove(&key) {
            shard.bytes -= old.bytes;
            shard.dirty_bytes -= usize::from(old.dirty) * old.bytes;
            *self.total_bytes.get_mut() -= old.bytes;
        }
    }

    pub fn clear(&mut self) {
        if *self.total_bytes.get_mut() == 0 {
            return;
        }
        for shard in &mut self.shards {
            let shard = shard.get_mut().expect("cache");
            shard.entries.clear();
            if shard.entries.capacity() > 1024 {
                shard.entries.shrink_to_fit();
            }
            shard.bytes = 0;
            shard.dirty_bytes = 0;
        }
        *self.total_bytes.get_mut() = 0;
    }

    pub fn drain_dirty(&mut self, all_dirty: bool) -> Vec<(K, Arc<V>)> {
        let mut entries = Vec::new();
        let mut dropped = 0usize;
        for shard in &mut self.shards {
            let shard = shard.get_mut().expect("cache");
            let overflow = !all_dirty && shard.bytes > self.shard_budget;
            if overflow {
                let before = shard.bytes;
                shard.evict_to(self.shard_budget * 3 / 4, true, &mut entries);
                dropped += before - shard.bytes;
            }
            if all_dirty || overflow {
                for (&key, entry) in &mut shard.entries {
                    if entry.dirty {
                        entry.dirty = false;
                        entries.push((key, Arc::clone(&entry.val)));
                    }
                }
                shard.dirty_bytes = 0;
            }
        }
        *self.total_bytes.get_mut() -= dropped;
        entries
    }

    pub fn count(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.read().expect("cache").entries.len())
            .sum()
    }

    pub fn bytes(&self) -> usize {
        self.total_bytes.load(Ordering::Relaxed)
    }

    pub fn budget(&self) -> usize {
        self.budget
    }
}
