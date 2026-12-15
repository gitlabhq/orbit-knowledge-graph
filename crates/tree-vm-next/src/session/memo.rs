use std::io;
use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val};

const MEMO_SHARDS: usize = 64;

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
        size_of::<Self>()
            + 16
            + self.vals.len() * size_of::<Val>()
            + self.wrote.len() * size_of::<Edge>()
            + self.out.len()
            + self.deps.len() * size_of::<DepKey>()
            + self.children.len() * size_of::<Arc<MemoEntry>>()
    }
}

#[derive(Default)]
struct MemoShard {
    entries: FxHashMap<MemoKey, Arc<MemoEntry>>,
    bytes: usize,
}

pub struct PhaseMemo {
    shards: Box<[RwLock<MemoShard>; MEMO_SHARDS]>,
    count: AtomicUsize,
    max_shard_bytes: usize,
    max_shard_entries: usize,
}

impl Default for PhaseMemo {
    fn default() -> Self {
        Self::new(64 * 1024 * 1024, 1_500_000)
    }
}

impl PhaseMemo {
    pub fn new(max_bytes: usize, max_entries: usize) -> Self {
        let mut memo = Self {
            shards: Box::new(std::array::from_fn(|_| RwLock::default())),
            count: AtomicUsize::new(0),
            max_shard_bytes: if max_bytes > 0 {
                (max_bytes / MEMO_SHARDS).max(4096)
            } else {
                0
            },
            max_shard_entries: usize::MAX,
        };
        memo.set_max_entries(max_entries);
        memo
    }

    pub fn set_max_entries(&mut self, max_entries: usize) {
        self.max_shard_entries = if max_entries > 0 {
            (max_entries / MEMO_SHARDS).max(64)
        } else {
            usize::MAX
        };
    }

    #[inline]
    pub fn enabled(&self) -> bool {
        self.max_shard_bytes > 0
    }

    #[inline]
    fn shard(&self, call_hash: u64) -> &RwLock<MemoShard> {
        &self.shards[(call_hash as usize) & (MEMO_SHARDS - 1)]
    }

    pub fn get(&self, call_hash: u64, key: &MemoKey) -> Option<Arc<MemoEntry>> {
        if !self.enabled() || self.count.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let guard = self.shard(call_hash).read().expect("memo");
        guard.entries.get(key).cloned()
    }

    pub fn insert(&self, call_hash: u64, key: MemoKey, entry: Arc<MemoEntry>) {
        if !self.enabled() {
            return;
        }
        let spill = usize::from(key.args.spilled()) * key.args.capacity() * size_of::<Val>();
        let bytes = size_of::<MemoKey>() + 24 + spill + entry.approx_bytes();
        if bytes > self.max_shard_bytes {
            return;
        }
        let mut shard = self.shard(call_hash).write().expect("memo");
        if shard.bytes + bytes > self.max_shard_bytes
            || shard.entries.len() >= self.max_shard_entries
        {
            self.count.fetch_sub(shard.entries.len(), Ordering::Relaxed);
            shard.entries.clear();
            shard.bytes = 0;
        }
        if shard.entries.insert(key, entry).is_none() {
            self.count.fetch_add(1, Ordering::Relaxed);
        }
        shard.bytes += bytes;
    }

    pub fn clear(&mut self) {
        if *self.count.get_mut() == 0 {
            return;
        }
        for shard in self.shards.iter_mut() {
            let guard = shard.get_mut().expect("memo");
            guard.entries.clear();
            if guard.entries.capacity() > 1024 {
                guard.entries.shrink_to_fit();
            }
            guard.bytes = 0;
        }
        *self.count.get_mut() = 0;
    }

    pub fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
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
