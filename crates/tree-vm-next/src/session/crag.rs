use std::mem::size_of;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::arena::{Id, Layout, Pool, Segs, map_spill_bytes};
use crate::base::val::{Loc, Val};

pub const PRIO_TOUCHED_BIT: u32 = 0x8000_0000;
pub const PRIO_MASK: u32 = 0x7FFF_FFFF;
pub const BATCH_FUNC_BIT: u32 = 0x8000_0000;

const MEMO_SHARDS: usize = 256;

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum DepKey {
    Source(u32),
    Tree(u32),
    Tag(u32, u32),
    Edge(Loc, u32),
    Set(u32),
    LookupKey(u32, u32, u32),
}

impl DepKey {
    #[inline]
    pub fn edge(phase: u16, at: Loc, kind: u16, slot: u32) -> Self {
        Self::Edge(at, ((phase as u32) << 16) | ((kind as u32) << 8) | slot)
    }

    #[inline]
    pub fn lookup_key(table_id: u64, key: u32) -> Self {
        Self::LookupKey(table_id as u32, (table_id >> 32) as u32, key)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: Id,
}

pub struct Memo {
    pub meta: u32,
    pub cost: u32,
    pub rev: u32,
    pub prio: AtomicU32,
    pub key: Id,
    pub val: Id,
    pub edges: Id,
    pub out: Id,
    pub dep_keys: Id,
    pub dep_memos: Id,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CragBytes {
    pub memos: usize,
    pub pools: usize,
}

#[inline]
fn encode_meta(phase: u16, func: u32) -> u32 {
    ((phase as u32) << 17) | ((func & BATCH_FUNC_BIT) >> 15) | (func & 0xFFFF)
}

#[inline]
fn func_bit(meta_val: u32) -> (usize, u64) {
    let bit = (meta_val.wrapping_mul(0x9E37_79B9) >> 22) as usize;
    (bit >> 6, 1u64 << (bit & 63))
}

type MemoShard = RwLock<FxHashMap<u64, SmallVec<[Id; 1]>>>;

pub struct Crag {
    pub memos: Segs<Memo>,
    clock: AtomicU32,
    buckets: Box<[MemoShard; MEMO_SHARDS]>,
    has_func: [AtomicU64; 16],
    stats: Box<[(AtomicU32, AtomicU32); 512]>,
    pub vals: Pool<Val>,
    pub edges: Pool<Edge>,
    pub out: Pool<u8>,
    pub dep_keys: Pool<(DepKey, u32)>,
    pub dep_memos: Pool<u32>,
}

impl Default for Crag {
    fn default() -> Self {
        const {
            assert!(size_of::<DepKey>() == 16 && size_of::<Memo>() == 40);
        }
        let layout = Layout::default();
        Self {
            memos: Segs::new(layout),
            clock: AtomicU32::new(0),
            buckets: Box::new(std::array::from_fn(|_| RwLock::default())),
            has_func: std::array::from_fn(|_| AtomicU64::new(0)),
            stats: Box::new(std::array::from_fn(|_| {
                (AtomicU32::new(0), AtomicU32::new(0))
            })),
            vals: Pool::new(layout),
            edges: Pool::new(layout),
            out: Pool::new(layout),
            dep_keys: Pool::new(layout),
            dep_memos: Pool::new(layout),
        }
    }
}

impl Crag {
    pub fn len(&self) -> usize {
        self.memos.len()
    }

    pub fn is_empty(&self) -> bool {
        self.memos.is_empty()
    }

    #[inline]
    fn stat_slot(func: u32) -> usize {
        (func.wrapping_mul(0x9E37_79B9) as usize) & 511
    }

    #[inline]
    pub fn memoize(&self, func: u32) -> bool {
        let (hits, misses) = &self.stats[Self::stat_slot(func)];
        let miss_count = misses.load(Ordering::Relaxed);
        miss_count < 8192 || hits.load(Ordering::Relaxed).saturating_mul(2000) >= miss_count
    }

    #[inline]
    pub fn note(&self, func: u32, hit: bool) {
        let (hits, misses) = &self.stats[Self::stat_slot(func)];
        if hit {
            hits.fetch_add(1, Ordering::Relaxed);
        } else {
            misses.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn find(&self, hash_val: u64, phase: u16, func: u32, key: &[Val]) -> SmallVec<[Id; 2]> {
        let meta_val = encode_meta(phase, func);
        let (word, mask) = func_bit(meta_val);
        if self.has_func[word].load(Ordering::Relaxed) & mask == 0 {
            return SmallVec::new();
        }
        let guard = self.buckets[(hash_val as usize) & (MEMO_SHARDS - 1)]
            .read()
            .expect("crag");
        guard
            .get(&hash_val)
            .into_iter()
            .flatten()
            .rev()
            .copied()
            .filter(|&id| {
                let memo = self.memos.get(id);
                memo.meta == meta_val && self.vals.get(memo.key) == key
            })
            .collect()
    }

    pub fn touch(&self, id: Id) {
        let memo = self.memos.get(id);
        let prio = self.clock.load(Ordering::Relaxed).saturating_add(memo.cost) | PRIO_TOUCHED_BIT;
        if memo.prio.load(Ordering::Relaxed) != prio {
            memo.prio.store(prio, Ordering::Relaxed);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn push(
        &self,
        hash_val: u64,
        phase: u16,
        func: u32,
        cost: u32,
        rev: u32,
        prio: Option<u32>,
        key: &[Val],
        val: &[Val],
        wrote: &[Edge],
        out: &[u8],
        dep_keys: &[(DepKey, u32)],
        dep_memos: &[u32],
    ) -> Id {
        let meta_val = if prio.is_some() {
            func
        } else {
            encode_meta(phase, func)
        };
        let initial_prio = prio
            .unwrap_or_else(|| self.clock.load(Ordering::Relaxed).saturating_add(cost) & PRIO_MASK);
        let id = self.memos.push(Memo {
            meta: meta_val,
            cost,
            rev,
            prio: AtomicU32::new(initial_prio),
            key: self.vals.push(key),
            val: self.vals.push(val),
            edges: self.edges.push(wrote),
            out: self.out.push(out),
            dep_keys: self.dep_keys.push(dep_keys),
            dep_memos: self.dep_memos.push(dep_memos),
        });
        let mut guard = self.buckets[(hash_val as usize) & (MEMO_SHARDS - 1)]
            .write()
            .expect("crag");
        let list = guard.entry(hash_val).or_default();
        if list.len() < 4 {
            list.push(id);
        } else {
            list[0] = id;
        }
        let (word, mask) = func_bit(meta_val);
        if self.has_func[word].load(Ordering::Relaxed) & mask == 0 {
            self.has_func[word].fetch_or(mask, Ordering::Relaxed);
        }
        id
    }

    pub fn evict(&mut self, target: usize) {
        let memos = &self.memos;
        let mut candidates: Vec<(u32, u64, Id)> = self
            .buckets
            .iter_mut()
            .flat_map(|shard| shard.get_mut().expect("crag").iter())
            .flat_map(|(&hash_val, list)| {
                list.iter().filter_map(move |&id| {
                    let prio = memos.get(id).prio.load(Ordering::Relaxed);
                    (prio >= PRIO_TOUCHED_BIT).then_some((prio, hash_val, id))
                })
            })
            .collect();
        let next = Self::default();
        for (dst, src) in next.stats.iter().zip(self.stats.iter()) {
            dst.0
                .store(src.0.load(Ordering::Relaxed) >> 1, Ordering::Relaxed);
            dst.1
                .store(src.1.load(Ordering::Relaxed) >> 1, Ordering::Relaxed);
        }
        let start = if candidates.len() > target {
            let cut = candidates.len() - target;
            let pivot_prio = candidates
                .select_nth_unstable_by_key(cut, |entry| entry.0)
                .1
                .0;
            next.clock.store(pivot_prio & PRIO_MASK, Ordering::Relaxed);
            cut
        } else {
            0
        };
        for &(prio, hash_val, id) in &candidates[start..] {
            let memo = self.memos.get(id);
            let raw_keys = self.dep_keys.get(memo.dep_keys);
            let raw_memos = self.dep_memos.get(memo.dep_memos);
            let flat: Vec<_>;
            let kept_keys = if raw_memos.is_empty() {
                raw_keys
            } else if raw_memos.len() <= 8 {
                flat = self.flatten_deps(raw_keys, raw_memos).into_iter().collect();
                if flat.len() > 64 {
                    continue;
                }
                &flat
            } else {
                continue;
            };
            next.push(
                hash_val,
                0,
                memo.meta,
                memo.cost,
                memo.rev,
                Some(prio & PRIO_MASK),
                self.vals.get(memo.key),
                self.vals.get(memo.val),
                self.edges.get(memo.edges),
                self.out.get(memo.out),
                kept_keys,
                &[],
            );
        }
        *self = next;
    }

    pub fn flatten_deps(
        &self,
        raw_keys: &[(DepKey, u32)],
        raw_memos: &[u32],
    ) -> FxHashMap<DepKey, u32> {
        let mut keys = FxHashMap::default();
        for &(dep_key, ver) in raw_keys {
            keys.entry(dep_key).or_insert(ver);
        }
        let mut stack = raw_memos.to_vec();
        let mut seen = FxHashSet::default();
        while let Some(id) = stack.pop() {
            if seen.insert(id) {
                let memo = self.memos.get(Id(id));
                for &(dep_key, ver) in self.dep_keys.get(memo.dep_keys) {
                    keys.entry(dep_key).or_insert(ver);
                }
                stack.extend(self.dep_memos.get(memo.dep_memos));
            }
        }
        keys
    }

    pub fn bytes(&self) -> CragBytes {
        let bucket_bytes: usize = self
            .buckets
            .iter()
            .map(|shard| map_spill_bytes(&shard.read().expect("crag")))
            .sum();
        let pools = self.vals.bytes()
            + self.edges.bytes()
            + self.out.bytes()
            + self.dep_keys.bytes()
            + self.dep_memos.bytes();
        CragBytes {
            memos: self.memos.bytes() + bucket_bytes,
            pools,
        }
    }
}
