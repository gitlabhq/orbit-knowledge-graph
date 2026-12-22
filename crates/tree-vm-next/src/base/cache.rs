use std::hash::{BuildHasher, Hash};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use parking_lot::RwLock;
use quick_cache::sync::Cache as QuickCache;
use quick_cache::{OptionsBuilder, Weighter};
use rustc_hash::{FxBuildHasher, FxHashMap};

const CACHE_SHARDS: usize = 16;
const COUNT_MASK: u64 = (1 << 28) - 1;
const COUNTS_MASK: u64 = (1 << 56) - 1;
const HIT_SHIFT: u32 = 28;
const PIN_BIT: u64 = 1 << 56;
const PROBE_SHIFT: u32 = 58;
const PROBE_INC: u64 = 1 << PROBE_SHIFT;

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
    pub fn delta(&self, b: &Self) -> Self {
        Self {
            name: self.name,
            hits: self.hits.saturating_sub(b.hits),
            misses: self.misses.saturating_sub(b.misses),
            inserts: self.inserts.saturating_sub(b.inserts),
            gated: self.gated.saturating_sub(b.gated),
            live_bytes: self.live_bytes,
            budget_bytes: self.budget_bytes,
        }
    }
}

#[inline]
fn counts(raw: u64) -> (u64, u64) {
    ((raw >> HIT_SHIFT) & COUNT_MASK, raw & COUNT_MASK)
}

type Entry<V> = (Arc<V>, usize);
type InnerCache<K, V> = QuickCache<K, Entry<V>, ByteWeighter, FxBuildHasher>;
type DirtyShard<K, V> = RwLock<FxHashMap<K, Entry<V>>>;

#[derive(Clone, Default)]
struct ByteWeighter;

impl<K, V: ?Sized> Weighter<K, Entry<V>> for ByteWeighter {
    #[inline]
    fn weight(&self, _key: &K, val: &Entry<V>) -> u64 {
        val.1 as u64
    }
}

#[repr(align(128))]
#[derive(Default)]
struct GateSlot(AtomicU64);

pub struct Cache<K, V: ?Sized, const SHARDS: usize = CACHE_SHARDS> {
    clean: InnerCache<K, V>,
    dirty: Box<[DirtyShard<K, V>]>,
    dirty_bytes: AtomicUsize,
    clean_hint: AtomicUsize,
    stats: [AtomicU64; 3],
    profiling: AtomicBool,
    budget: usize,
    gate: Vec<GateSlot>,
    global_gate: GateSlot,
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
        debug_assert!(SHARDS.is_power_of_two());
        Self {
            clean: Self::make_clean(budget),
            dirty: (0..SHARDS).map(|_| RwLock::default()).collect(),
            dirty_bytes: AtomicUsize::new(0),
            clean_hint: AtomicUsize::new(0),
            stats: Default::default(),
            profiling: AtomicBool::new(false),
            budget,
            gate: Vec::new(),
            global_gate: GateSlot::default(),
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

    pub fn reset_gate(&mut self, buckets: usize) {
        self.gate.resize_with(buckets, GateSlot::default);
        for slot in &mut self.gate {
            *slot.0.get_mut() = 0;
        }
        *self.global_gate.0.get_mut() = 0;
        *self.clean_hint.get_mut() = self.bytes();
    }

    #[inline]
    pub fn is_useful(&self, bucket: u32) -> bool {
        if self.budget == 0 {
            return false;
        }
        if self.clean_hint.load(Ordering::Relaxed) < self.budget.div_ceil(2) {
            return true;
        }
        self.gate.get(bucket as usize).is_none_or(|slot| {
            let s = slot.0.load(Ordering::Relaxed);
            if s & PIN_BIT != 0 {
                return true;
            }
            let (hits, misses) = counts(s);
            let (gh, gm) = counts(self.global_gate.0.load(Ordering::Relaxed));
            let pass_base = hits * 8 >= misses;
            let pass_dyn = gh + gm < 32
                || hits * 2 >= misses
                || hits.saturating_mul(gm.max(1)).saturating_mul(2) >= misses.saturating_mul(gh);
            misses < 256
                || (pass_base && pass_dyn)
                || (slot.0.fetch_add(PROBE_INC, Ordering::Relaxed) >> PROBE_SHIFT) == 0
        })
    }

    #[inline]
    pub fn note_l1_hit(&self, bucket: u32) {
        if let Some(slot) = self.gate.get(bucket as usize) {
            let s = slot.0.load(Ordering::Relaxed);
            let (hits, misses) = counts(s);
            if s & PIN_BIT == 0 && hits * 2 < misses.max(1) {
                Self::bump_window(&slot.0, true, 2048);
            }
        }
    }

    #[inline]
    fn bump_window(slot: &AtomicU64, hit: bool, limit: u64) -> u64 {
        let inc = if hit { 1 << HIT_SHIFT } else { 1 };
        let prev = slot.fetch_add(inc, Ordering::Relaxed);
        let (ph, pm) = counts(prev);
        if ph + pm + 1 >= limit {
            let _ = slot.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                let (ch, cm) = counts(cur);
                (ch + cm >= limit)
                    .then_some((cur & !COUNTS_MASK) | ((ch >> 1) << HIT_SHIFT) | (cm >> 1))
            });
        }
        ph + pm
    }

    #[inline]
    pub fn pin(&self, bucket: u32) {
        if let Some(slot) = self.gate.get(bucket as usize)
            && slot.0.load(Ordering::Relaxed) & PIN_BIT == 0
        {
            slot.0.fetch_or(PIN_BIT, Ordering::Relaxed);
        }
    }

    fn slot(key: &K) -> usize {
        (FxBuildHasher.hash_one(key) as usize) & (SHARDS - 1)
    }

    #[inline]
    fn dirty_shard(&self, key: &K) -> Option<&DirtyShard<K, V>> {
        (self.dirty_bytes.load(Ordering::Relaxed) != 0).then(|| &self.dirty[Self::slot(key)])
    }

    pub fn contains(&self, key: K) -> bool {
        self.dirty_shard(&key)
            .is_some_and(|s| s.read().contains_key(&key))
            || self.clean.contains_key(&key)
    }

    pub fn get(&self, key: K) -> Option<Arc<V>> {
        let hit = self
            .dirty_shard(&key)
            .and_then(|s| s.read().get(&key).map(|(val, _)| Arc::clone(val)))
            .or_else(|| self.clean.get(&key).map(|(val, _)| val));
        self.bump(usize::from(hit.is_none()));
        hit
    }

    pub fn get_gated(&self, bucket: u32, key: K, pred: impl FnOnce(&V) -> bool) -> Option<Arc<V>> {
        let hit = self.get(key).filter(|val| pred(val));
        if let Some(slot) = self.gate.get(bucket as usize)
            && slot.0.load(Ordering::Relaxed) & PIN_BIT == 0
        {
            let n = Self::bump_window(&slot.0, hit.is_some(), 2048);
            if (n & 15) == 0 {
                Self::bump_window(&self.global_gate.0, hit.is_some(), 256);
            }
        }
        hit
    }

    pub fn insert_clean(&self, key: K, val: Arc<V>, bytes: usize) -> Arc<V> {
        let bytes = bytes.max(1);
        if self.budget == 0
            || bytes > self.budget
            || self
                .dirty_shard(&key)
                .is_some_and(|s| s.read().contains_key(&key))
        {
            return val;
        }
        self.clean.insert(key, (Arc::clone(&val), bytes));
        let half = self.budget.div_ceil(2);
        if self.clean_hint.load(Ordering::Relaxed) < half
            && self.clean_hint.fetch_add(bytes, Ordering::Relaxed) + bytes >= half
        {
            self.clean_hint
                .store(self.bytes().max(1), Ordering::Relaxed);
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
            let mut guard = self.dirty[Self::slot(&key)].write();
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
        if *self.dirty_bytes.get_mut() != 0
            && let Some((_, bytes)) = self.dirty[Self::slot(&key)].get_mut().remove(&key)
        {
            *self.dirty_bytes.get_mut() -= bytes;
        }
        self.clean.remove(&key);
    }

    pub fn clear(&mut self) {
        if *self.dirty_bytes.get_mut() != 0 {
            self.dirty
                .iter_mut()
                .for_each(|s| *s.get_mut() = FxHashMap::default());
            *self.dirty_bytes.get_mut() = 0;
        }
        if self.clean.weight() > 1024 * 1024 || *self.clean_hint.get_mut() > 1024 * 1024 {
            self.clean = Self::make_clean(self.budget);
        } else if self.clean.weight() > 0 || *self.clean_hint.get_mut() != 0 {
            self.clean.clear();
        }
        *self.clean_hint.get_mut() = 0;
        self.reset_gate(self.gate.len());
    }

    pub fn clear_clean(&self) {
        self.clean.clear();
    }

    pub fn drain_dirty(&mut self, all_dirty: bool) -> Vec<(K, Arc<V>)> {
        if *self.dirty_bytes.get_mut() == 0 || (!all_dirty && self.bytes() <= self.budget) {
            return Vec::new();
        }
        let mut entries = Vec::new();
        for shard in &mut self.dirty {
            for (key, (val, bytes)) in std::mem::take(shard.get_mut()) {
                if !all_dirty && self.budget > 0 && bytes <= self.budget {
                    self.clean.insert(key, (Arc::clone(&val), bytes));
                    *self.clean_hint.get_mut() = (*self.clean_hint.get_mut()).max(1);
                }
                entries.push((key, val));
            }
        }
        *self.dirty_bytes.get_mut() = 0;
        entries
    }

    pub fn count(&self) -> usize {
        self.clean.len() + self.dirty.iter().map(|s| s.read().len()).sum::<usize>()
    }

    pub fn bytes(&self) -> usize {
        self.clean.weight() as usize + self.dirty_bytes.load(Ordering::Relaxed)
    }
}
