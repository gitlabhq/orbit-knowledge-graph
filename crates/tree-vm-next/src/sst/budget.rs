use std::any::{Any, TypeId, type_name};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use quick_cache::sync::Cache as QuickCache;
use quick_cache::{OptionsBuilder, Weighter};
use rustc_hash::FxBuildHasher;
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryBudget {
    pub total_bytes: usize,
    pub max_threads: usize,
    pub wave_size: usize,
}

impl Default for MemoryBudget {
    fn default() -> Self {
        Self::from_total_bytes(1024 * 1024 * 1024)
    }
}

impl MemoryBudget {
    pub fn from_total_bytes(total_bytes: usize) -> Self {
        let wave_size = match total_bytes {
            n if n >= 2048 * 1024 * 1024 => 1024,
            n if n >= 1024 * 1024 * 1024 => 512,
            n if n >= 512 * 1024 * 1024 => 256,
            n if n >= 256 * 1024 * 1024 => 128,
            _ => 64,
        };
        Self {
            total_bytes,
            max_threads: rayon::current_num_threads().max(1),
            wave_size,
        }
    }

    pub fn share(&self, pct: usize) -> usize {
        self.total_bytes * pct / 100
    }
}

#[derive(Clone, Debug, Default, Serialize)]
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

#[derive(Clone, Debug, Serialize)]
pub struct TableStats {
    pub name: String,
    pub live_ram_bytes: usize,
    pub spilled_disk_bytes: u64,
    pub levels: usize,
    pub spills: u64,
    pub compactions: u64,
    pub hot_hits: u64,
    pub mem_hits: u64,
    pub sst_hits: u64,
    pub misses: u64,
    pub bloom_skips: u64,
}

#[derive(Default)]
pub struct TableMetrics {
    pub spills: AtomicU64,
    pub compactions: AtomicU64,
    pub hot_hits: AtomicU64,
    pub mem_hits: AtomicU64,
    pub sst_hits: AtomicU64,
    pub misses: AtomicU64,
    pub bloom_skips: AtomicU64,
}

impl TableMetrics {
    #[inline]
    pub fn inc(&self, profiling: bool, counter: &AtomicU64) {
        if profiling {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn snapshot(
        &self,
        name: String,
        live_ram_bytes: usize,
        spilled_disk_bytes: u64,
        levels: usize,
    ) -> TableStats {
        TableStats {
            name,
            live_ram_bytes,
            spilled_disk_bytes,
            levels,
            spills: self.spills.load(Ordering::Relaxed),
            compactions: self.compactions.load(Ordering::Relaxed),
            hot_hits: self.hot_hits.load(Ordering::Relaxed),
            mem_hits: self.mem_hits.load(Ordering::Relaxed),
            sst_hits: self.sst_hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            bloom_skips: self.bloom_skips.load(Ordering::Relaxed),
        }
    }
}

type HotKey = (TypeId, u64);
type HotVal = (Arc<dyn Any + Send + Sync>, usize, &'static str);

#[derive(Clone, Default)]
struct HotWeighter;

impl Weighter<HotKey, HotVal> for HotWeighter {
    #[inline]
    fn weight(&self, _: &HotKey, val: &HotVal) -> u64 {
        val.1 as u64
    }
}

#[repr(align(64))]
#[derive(Default)]
struct StatShard {
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
}

#[inline]
fn mix_epoch(epoch: u32, key_hash: u64) -> u64 {
    if epoch == 0 {
        key_hash
    } else {
        key_hash ^ u64::from(epoch).wrapping_mul(0x9e37_79b9_7f4a_7c15)
    }
}

pub struct HotCache {
    persistent: QuickCache<HotKey, HotVal, HotWeighter, FxBuildHasher>,
    ephemeral: QuickCache<HotKey, HotVal, HotWeighter, FxBuildHasher>,
    budget: usize,
    persistent_budget: usize,
    ephemeral_budget: usize,
    ephemeral_inserts: AtomicU64,
    over_half: AtomicBool,
    has_ephemeral: AtomicBool,
    phase_gen: AtomicU32,
    stats: [StatShard; 8],
    profiling: AtomicBool,
}

impl HotCache {
    fn build_tier(
        budget: usize,
        min_per_shard: usize,
        max_shards: usize,
    ) -> QuickCache<HotKey, HotVal, HotWeighter, FxBuildHasher> {
        let shards = (budget / min_per_shard)
            .clamp(1, max_shards)
            .next_power_of_two()
            .min(max_shards);
        let cap = (budget - budget % shards).max(budget.min(shards)).max(1) as u64;
        let opts = OptionsBuilder::new()
            .shards(shards)
            .weight_capacity(cap)
            .estimated_items_capacity(shards * 32)
            .ghost_allocation(0.25)
            .build()
            .expect("hot cache options");
        QuickCache::with_options(opts, HotWeighter, FxBuildHasher, Default::default())
    }

    pub fn new(budget: usize) -> Self {
        let persistent_budget = budget * 70 / 100;
        let ephemeral_budget = budget - persistent_budget;
        Self {
            persistent: Self::build_tier(persistent_budget, 64 * 1024, 32),
            ephemeral: Self::build_tier(ephemeral_budget, 16 * 1024, 128),
            budget,
            persistent_budget,
            ephemeral_budget,
            ephemeral_inserts: AtomicU64::new(0),
            over_half: AtomicBool::new(false),
            has_ephemeral: AtomicBool::new(false),
            phase_gen: AtomicU32::new(1),
            stats: Default::default(),
            profiling: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn phase_gen(&self) -> u32 {
        self.phase_gen.load(Ordering::Relaxed)
    }

    pub fn bump_phase_gen(&self) -> u32 {
        let next = self.phase_gen.fetch_add(1, Ordering::AcqRel) + 1;
        if self.has_ephemeral.swap(false, Ordering::AcqRel) {
            self.ephemeral.clear();
            self.ephemeral_inserts.store(0, Ordering::Relaxed);
            self.over_half.store(false, Ordering::Relaxed);
        }
        next
    }

    #[inline]
    pub fn set_profiling(&self, on: bool) {
        self.profiling.store(on, Ordering::Relaxed);
    }

    #[inline]
    pub fn is_profiling(&self) -> bool {
        self.profiling.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn over_half_budget(&self) -> bool {
        self.over_half.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn budget(&self) -> usize {
        self.budget
    }

    #[inline]
    pub fn bytes(&self) -> usize {
        (self.persistent.weight() + self.ephemeral.weight()) as usize
    }

    #[inline]
    pub fn count(&self) -> usize {
        self.persistent.len() + self.ephemeral.len()
    }

    #[inline]
    pub fn ephemeral_count(&self) -> usize {
        self.ephemeral.len()
    }

    #[inline]
    pub fn get<V: Any + Send + Sync>(&self, epoch: u32, key_hash: u64) -> Option<Arc<V>> {
        let tier = if epoch == 0 {
            &self.persistent
        } else {
            &self.ephemeral
        };
        let key = (TypeId::of::<V>(), mix_epoch(epoch, key_hash));
        let hit = tier
            .get(&key)
            .and_then(|(val, _, _)| val.downcast::<V>().ok());
        if self.profiling.load(Ordering::Relaxed) {
            let shard = &self.stats[(key_hash as usize) & 7];
            if hit.is_some() {
                shard.hits.fetch_add(1, Ordering::Relaxed);
            } else {
                shard.misses.fetch_add(1, Ordering::Relaxed);
            }
        }
        hit
    }

    #[inline]
    pub fn insert<V: Any + Send + Sync>(
        &self,
        epoch: u32,
        key_hash: u64,
        val: Arc<V>,
        bytes: usize,
    ) {
        let bytes = bytes.max(1);
        let (tier, cap) = if epoch == 0 {
            (&self.persistent, self.persistent_budget)
        } else {
            (&self.ephemeral, self.ephemeral_budget)
        };
        if cap == 0 || bytes > cap {
            return;
        }
        if epoch != 0 && !self.has_ephemeral.load(Ordering::Relaxed) {
            self.has_ephemeral.store(true, Ordering::Relaxed);
        }
        let tag = type_name::<V>()
            .split('<')
            .next()
            .unwrap_or("")
            .rsplit("::")
            .next()
            .unwrap_or("other");
        tier.insert(
            (TypeId::of::<V>(), mix_epoch(epoch, key_hash)),
            (val, bytes, tag),
        );
        if self.profiling.load(Ordering::Relaxed) {
            self.stats[(key_hash as usize) & 7]
                .inserts
                .fetch_add(1, Ordering::Relaxed);
        }
        if epoch != 0
            && !self.over_half.load(Ordering::Relaxed)
            && self.ephemeral_inserts.fetch_add(1, Ordering::Relaxed) & 4095 == 4095
            && (self.ephemeral.weight() as usize) >= self.ephemeral_budget * 35 / 100
        {
            self.over_half.store(true, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn remove<V: Any + Send + Sync>(&self, epoch: u32, key_hash: u64) {
        let tier = if epoch == 0 {
            &self.persistent
        } else {
            &self.ephemeral
        };
        tier.remove(&(TypeId::of::<V>(), mix_epoch(epoch, key_hash)));
    }

    pub fn clear(&self) {
        self.persistent.clear();
        self.ephemeral.clear();
        self.ephemeral_inserts.store(0, Ordering::Relaxed);
        self.over_half.store(false, Ordering::Relaxed);
        self.has_ephemeral.store(false, Ordering::Relaxed);
    }

    pub fn bytes_by_type(&self) -> BTreeMap<&'static str, usize> {
        let mut out = BTreeMap::new();
        for (_, val) in self.persistent.iter().chain(self.ephemeral.iter()) {
            *out.entry(val.2).or_default() += val.1;
        }
        out
    }

    pub fn snapshot(&self) -> CacheSnapshot {
        let (mut hits, mut misses, mut inserts) = (0u64, 0u64, 0u64);
        for shard in &self.stats {
            hits += shard.hits.load(Ordering::Relaxed);
            misses += shard.misses.load(Ordering::Relaxed);
            inserts += shard.inserts.load(Ordering::Relaxed);
        }
        CacheSnapshot {
            name: "hot",
            hits,
            misses,
            inserts,
            gated: 0,
            live_bytes: self.bytes(),
            budget_bytes: self.budget,
        }
    }
}
