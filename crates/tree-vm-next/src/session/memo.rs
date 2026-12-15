use std::io;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use smallvec::SmallVec;

use crate::base::Cache;
use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DepKey {
    Source(u32),
    Tree(u32),
    Tag(u32, Sym),
    Edge(Loc, u32),
    Set(Sym),
    LookupKey(u64, Sym),
}

impl DepKey {
    #[inline]
    pub fn edge(phase: u16, at: Loc, kind: u16, slot: u32) -> Self {
        Self::Edge(at, ((phase as u32) << 16) | ((kind as u32) << 8) | slot)
    }

    #[inline]
    pub fn lookup_key(table_id: u64, key: Sym) -> Self {
        Self::LookupKey(table_id, key)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Edge {
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: SmallVec<[Val; 4]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MemoKey {
    pub func: u32,
    pub scope: u32,
    pub phase: u16,
    pub batch: bool,
    pub args: SmallVec<[Val; 8]>,
}

pub struct MemoEntry {
    pub key: MemoKey,
    pub vals: Box<[Val]>,
    pub wrote: Box<[Edge]>,
    pub out: Box<[u8]>,
    pub deps: Box<[DepKey]>,
    pub children: Box<[Arc<MemoEntry>]>,
}

impl Drop for MemoEntry {
    fn drop(&mut self) {
        if self.children.is_empty() {
            return;
        }
        let mut stack: Vec<Arc<MemoEntry>> = std::mem::take(&mut self.children).into_vec();
        while let Some(child) = stack.pop() {
            if let Some(mut inner) = Arc::into_inner(child) {
                stack.extend(std::mem::take(&mut inner.children));
            }
        }
    }
}

impl MemoEntry {
    fn approx_bytes(&self) -> usize {
        let spill =
            usize::from(self.key.args.spilled()) * self.key.args.capacity() * size_of::<Val>();
        size_of::<Self>()
            + 32
            + spill
            + self.vals.len() * size_of::<Val>()
            + self.wrote.len() * size_of::<Edge>()
            + self.out.len()
            + self.deps.len() * size_of::<DepKey>()
            + self.children.len() * size_of::<Arc<MemoEntry>>()
    }
}

const COUNT_MASK: u64 = (1 << 28) - 1;
const COUNTS_MASK: u64 = (1 << 56) - 1;
const HIT_SHIFT: u32 = 28;
const PIN_BIT: u64 = 1 << 56;
const PROBE_SHIFT: u32 = 58;
const PROBE_INC: u64 = 1 << PROBE_SHIFT;

pub struct PhaseMemo {
    cache: Cache<u64, MemoEntry, 64>,
    func_stats: Vec<AtomicU64>,
}

impl Default for PhaseMemo {
    fn default() -> Self {
        Self::new(64 * 1024 * 1024)
    }
}

impl PhaseMemo {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            cache: Cache::new(max_bytes),
            func_stats: Vec::new(),
        }
    }

    pub fn reset_stats(&mut self, funcs: usize) {
        self.func_stats.resize_with(funcs, || AtomicU64::new(0));
        for slot in &mut self.func_stats {
            *slot.get_mut() = 0;
        }
    }

    #[inline]
    pub fn enabled(&self) -> bool {
        self.cache.budget() > 0
    }

    #[inline]
    pub fn is_useful(&self, func: u32) -> bool {
        if self.cache.used_bytes() * 2 < self.cache.budget() {
            return true;
        }
        self.func_stats.get(func as usize).is_none_or(|slot| {
            let s = slot.load(Ordering::Relaxed);
            if s & PIN_BIT != 0 {
                return true;
            }
            let misses = s & COUNT_MASK;
            let hits = (s >> HIT_SHIFT) & COUNT_MASK;
            misses < 256
                || hits * 32 >= misses
                || (slot.fetch_add(PROBE_INC, Ordering::Relaxed) >> PROBE_SHIFT) == 0
        })
    }

    #[inline]
    pub fn pin(&self, func: u32) {
        if let Some(slot) = self.func_stats.get(func as usize)
            && slot.load(Ordering::Relaxed) & PIN_BIT == 0
        {
            slot.fetch_or(PIN_BIT, Ordering::Relaxed);
        }
    }

    pub fn get(&self, call_hash: u64, key: &MemoKey) -> Option<Arc<MemoEntry>> {
        let hit = self.cache.get(call_hash).filter(|entry| entry.key == *key);
        if let Some(slot) = self.func_stats.get(key.func as usize)
            && slot.load(Ordering::Relaxed) & PIN_BIT == 0
        {
            let inc = if hit.is_some() { 1 << HIT_SHIFT } else { 1 };
            let prev = slot.fetch_add(inc, Ordering::Relaxed);
            let hits = ((prev >> HIT_SHIFT) & COUNT_MASK) + u64::from(hit.is_some());
            let misses = (prev & COUNT_MASK) + u64::from(hit.is_none());
            if hits + misses >= 2048 {
                let _ = slot.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    let ch = (cur >> HIT_SHIFT) & COUNT_MASK;
                    let cm = cur & COUNT_MASK;
                    (ch + cm >= 2048)
                        .then_some((cur & !COUNTS_MASK) | ((ch >> 1) << HIT_SHIFT) | (cm >> 1))
                });
            }
        }
        hit
    }

    pub fn insert(&self, call_hash: u64, entry: Arc<MemoEntry>) {
        let bytes = entry.approx_bytes();
        let _ = self.cache.insert_clean(call_hash, entry, bytes);
    }

    pub fn clear(&mut self) {
        self.cache.clear();
        for slot in &mut self.func_stats {
            *slot.get_mut() = 0;
        }
    }

    pub fn len(&self) -> usize {
        self.cache.count()
    }

    pub fn is_empty(&self) -> bool {
        self.cache.used_bytes() == 0
    }
}

pub(crate) fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

pub(crate) fn to_bytes<T: Serialize + ?Sized>(val: &T) -> Vec<u8> {
    postcard::to_allocvec(val).expect("postcard encode")
}

pub(crate) fn from_bytes<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    postcard::from_bytes(bytes).map_err(|err| invalid(err.to_string()))
}
