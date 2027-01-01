pub mod rel;

use std::any::Any;
use std::io;
use std::mem::size_of;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::symbols::{ROOT, Sym, SymStr};
use crate::base::val::{Loc, TRUE, Val, Vals};
use crate::base::{cap_bytes, hash, map_bytes};
use crate::session::rel::{
    EDGE_PREFIX_LEN, TAG_COLD, TAG_DEPS, TAG_EDGE, TAG_OUT, TAG_SYM, TAG_TAGS, TAG_TREE,
    kv_phase_item, kv_u32,
};
use crate::sink::{CacheSnapshot, Event, MemorySnapshot, Signals};
use crate::sst::{MemoryBudget, SstOp, Store, from_bytes, invalid, to_bytes};
use crate::tree::{ColdData, TagMap, Tree};

pub use rel::DepKey;
pub(crate) use rel::{Edge, EdgeFrom, PreparedEdges, Rel, kind_tag};

const META_SESSION_KEY: &[u8] = b"Msession";
const META_FILES_KEY: &[u8] = b"Mfiles";

fn kv_sym(sym: Sym) -> [u8; 17] {
    let mut k = [TAG_SYM; 17];
    k[1..].copy_from_slice(&sym.to_be_bytes());
    k
}

pub(crate) fn encode_deps(deps: &[(DepKey, u32)]) -> Vec<u8> {
    lz4_flex::compress_prepend_size(&to_bytes(deps))
}

fn decode_deps(bytes: &[u8]) -> Option<Vec<(DepKey, u32)>> {
    lz4_flex::decompress_size_prepended(bytes)
        .ok()
        .and_then(|raw| from_bytes::<Vec<(DepKey, u32)>>(&raw).ok())
}

pub(crate) type EdgeTarget = (Loc, SmallVec<[Val; 1]>);
pub(crate) type NodeEdgeList = Arc<[EdgeTarget]>;

struct SymEntry(Sym, Arc<str>);
struct KeyEdges(u16, u32, Sym, Arc<[Loc]>);
struct NodeEdges(u16, Loc, u8, u16, NodeEdgeList);

#[inline]
fn sym_hash(sym: Sym) -> u64 {
    sym.0[0] ^ sym.0[1]
}

fn tag_map_bytes(map: &TagMap) -> usize {
    size_of::<TagMap>() + map_bytes(map) + 64
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct MemoKey {
    pub func: u32,
    pub scope: u32,
    pub phase: u16,
    pub single: bool,
    pub args: SmallVec<[Val; 2]>,
}

pub(crate) struct MemoDeps {
    pub deps: Box<[DepKey]>,
    pub children: Box<[Arc<MemoDeps>]>,
    pub weight: u32,
}

impl MemoDeps {
    pub fn new(deps: Box<[DepKey]>, children: Box<[Arc<MemoDeps>]>) -> Arc<Self> {
        let own = size_of::<Self>()
            + deps.len() * size_of::<DepKey>()
            + children.len() * size_of::<Arc<MemoDeps>>();
        let weight = children
            .iter()
            .fold(own as u32, |acc, c| acc.saturating_add(c.weight));
        Arc::new(Self {
            deps,
            children,
            weight,
        })
    }
}

impl Drop for MemoDeps {
    fn drop(&mut self) {
        if self.children.is_empty() {
            return;
        }
        let mut stack = std::mem::take(&mut self.children).into_vec();
        while let Some(child) = stack.pop() {
            if let Some(mut inner) = Arc::into_inner(child) {
                stack.extend(std::mem::take(&mut inner.children));
            }
        }
    }
}

pub(crate) struct MemoEntry {
    pub key: MemoKey,
    pub vals: Box<[Val]>,
    pub deps: Arc<MemoDeps>,
}

impl MemoEntry {
    pub(crate) fn approx_bytes(&self) -> usize {
        let spill =
            usize::from(self.key.args.spilled()) * self.key.args.capacity() * size_of::<Val>();
        size_of::<Self>()
            + 32
            + spill
            + self.vals.len() * size_of::<Val>()
            + self.deps.weight as usize
    }
}

pub(crate) struct SubtreeEntry {
    pub index: u16,
    pub loc: Loc,
    pub caps: SmallVec<[Vals; 2]>,
    pub buckets: FxHashMap<Sym, Box<[Loc]>>,
    pub deps: Arc<MemoDeps>,
}

impl SubtreeEntry {
    pub(crate) fn approx_bytes(&self) -> usize {
        let bucket_bytes: usize = self
            .buckets
            .values()
            .map(|locs| locs.len() * size_of::<Loc>() + 48)
            .sum();
        size_of::<Self>() + bucket_bytes + self.deps.weight as usize + 64
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct Fingerprint(pub [u8; 20]);

impl Fingerprint {
    pub fn of(bytes: &[u8]) -> Self {
        let hash = twox_hash::XxHash3_128::oneshot(bytes);
        let mut out = [0u8; 20];
        out[..16].copy_from_slice(&hash.to_le_bytes());
        out[16..20].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        Self(out)
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct TreeMeta {
    pub name: String,
    #[serde(skip)]
    pub name_sym: Sym,
    pub set: Sym,
    pub scope: u32,
    pub version: u32,
    pub root: u32,
    #[serde(skip)]
    pub nodes: u32,
    pub alive: bool,
    pub has_mounts: bool,
    pub fingerprint: Fingerprint,
    #[serde(skip)]
    pub local_done: bool,
}

#[derive(Clone, Default)]
pub struct Config {
    pub budget_ms: u64,
    pub budgets: FxHashMap<String, u64>,
    pub max_edges: usize,
    pub max_steps: u64,
    pub abort: Option<Arc<AtomicBool>>,
}

pub struct PreparedTree {
    pub(crate) tree: Tree,
    pub(crate) tree_encoded: Vec<u8>,
    pub(crate) cold_encoded: Vec<u8>,
    pub(crate) local_deps: Option<Vec<u8>>,
    pub(crate) edges: PreparedEdges,
}

impl PreparedTree {
    pub(crate) fn encode(
        tree: Tree,
        cold: Option<ColdData>,
        local_deps: Option<Vec<u8>>,
        edges: PreparedEdges,
    ) -> Self {
        let cold = cold.unwrap_or_default();
        let tree_encoded = to_bytes(&tree);
        let cold_encoded = to_bytes(&cold);
        Self {
            tree,
            tree_encoded,
            cold_encoded,
            local_deps,
            edges,
        }
    }
}

type StoredMeta = (Arc<[Sym]>, Vec<TreeMeta>, u16, u32, Rel, FxHashSet<u32>);

pub struct Session {
    pub(crate) items: Vec<TreeMeta>,
    pub(crate) rel: Rel,
    pub memo_stats: Vec<AtomicU64>,
    pub(crate) bits: Arc<[Sym]>,
    pub(crate) store: Store,
    pub completed_phase: usize,
    pub(crate) cfg: Config,
    dirty_strings: Mutex<FxHashMap<Sym, Arc<str>>>,
    pub(crate) name_map: FxHashMap<String, u32>,
    tagged_trees: FxHashSet<u32>,
    pub phase_limit: u16,
}

impl Default for Session {
    fn default() -> Self {
        Self::from_store(Store::in_memory(MemoryBudget::default()), Arc::default())
    }
}

pub trait OutputSource {
    fn item_name(&self, id: u32) -> &str;
    fn for_each_output(&self, f: impl FnMut(u16, u32, &[u8]) -> io::Result<()>) -> io::Result<()>;
}

pub struct ExportStore {
    items: Vec<TreeMeta>,
    store: Store,
}

impl ExportStore {
    pub fn items(&self) -> &[TreeMeta] {
        &self.items
    }

    pub fn alive_names(&self) -> impl Iterator<Item = &str> {
        self.items
            .iter()
            .filter(|item| item.alive && !item.name.is_empty())
            .map(|item| item.name.as_str())
    }

    pub fn alive_count(&self) -> usize {
        self.alive_names().count()
    }
}

impl OutputSource for ExportStore {
    fn item_name(&self, id: u32) -> &str {
        self.items
            .get(id as usize)
            .map_or("", |meta| meta.name.as_str())
    }

    fn for_each_output(&self, f: impl FnMut(u16, u32, &[u8]) -> io::Result<()>) -> io::Result<()> {
        for_each_store_output(&self.store, &self.items, f)
    }
}

impl OutputSource for Session {
    fn item_name(&self, id: u32) -> &str {
        self.items
            .get(id as usize)
            .map_or("", |meta| meta.name.as_str())
    }

    fn for_each_output(&self, f: impl FnMut(u16, u32, &[u8]) -> io::Result<()>) -> io::Result<()> {
        for_each_store_output(&self.store, &self.items, f)
    }
}

impl Session {
    fn from_store(mut store: Store, bits: Arc<[Sym]>) -> Self {
        store.set_prefix_filter(TAG_EDGE, EDGE_PREFIX_LEN);
        Self {
            items: Vec::new(),
            rel: Rel::default(),
            memo_stats: Vec::new(),
            bits,
            store,
            completed_phase: 0,
            cfg: Config::default(),
            dirty_strings: Mutex::new(FxHashMap::default()),
            name_map: FxHashMap::default(),
            tagged_trees: FxHashSet::default(),
            phase_limit: 0,
        }
    }

    pub fn into_export(mut self) -> ExportStore {
        self.store.release_for_export();
        ExportStore {
            items: self.items,
            store: self.store,
        }
    }

    pub fn items(&self) -> &[TreeMeta] {
        &self.items
    }

    pub fn set_config(&mut self, cfg: Config) {
        self.cfg = cfg;
    }

    pub fn with_abort<R>(&mut self, flag: Arc<AtomicBool>, f: impl FnOnce(&mut Self) -> R) -> R {
        let prev = self.cfg.abort.replace(flag);
        let out = f(self);
        self.cfg.abort = prev;
        out
    }

    pub fn alive_count(&self) -> usize {
        self.alive_names().count()
    }

    pub fn budget(&self) -> &MemoryBudget {
        self.store.budget()
    }

    pub(crate) fn commit_edges(
        &mut self,
        deltas: &[(Edge, bool)],
        mem_only: bool,
    ) -> io::Result<usize> {
        self.rel.commit_with(&mut self.store, deltas, mem_only)
    }

    pub fn ephemeral_memo_count(&self) -> usize {
        self.store.hot().ephemeral_count()
    }

    #[inline]
    pub(crate) fn note_tree_mutated(&mut self, id: u32) {
        self.items[id as usize].version += 1;
        self.rel.widen_edge_kinds(id);
        self.rel.bump(DepKey::Tree(id));
    }

    #[inline]
    pub(crate) fn get_persistent_cached<V: Any + Send + Sync>(&self, key: u64) -> Option<Arc<V>> {
        self.store.hot().get_persistent(key)
    }

    #[inline]
    pub(crate) fn put_persistent_cached<V: Any + Send + Sync>(
        &self,
        key: u64,
        val: Arc<V>,
        bytes: usize,
    ) {
        self.store.hot().insert_persistent(key, val, bytes);
    }

    #[inline]
    pub(crate) fn get_cached_node_edges(
        &self,
        kind: u16,
        at: Loc,
        slot: u8,
    ) -> Option<(u16, NodeEdgeList)> {
        let h = hash(&(kind, at, slot));
        self.store
            .hot()
            .get_ephemeral::<NodeEdges>(h)
            .filter(|e| e.0 == kind && e.1 == at && e.2 == slot)
            .map(|e| (e.3, Arc::clone(&e.4)))
    }

    #[inline]
    pub(crate) fn node_edges(
        &self,
        kind: u16,
        at: Loc,
        slot: usize,
        from_kind: u16,
        max_phase: u16,
    ) -> SmallVec<[EdgeTarget; 4]> {
        self.rel.edges(
            &self.store,
            kind,
            EdgeFrom::Node(at),
            slot,
            from_kind,
            max_phase,
        )
    }

    #[inline]
    pub(crate) fn put_cached_node_edges(
        &self,
        kind: u16,
        at: Loc,
        slot: u8,
        from_kind: u16,
        edges: SmallVec<[EdgeTarget; 4]>,
    ) {
        let h = hash(&(kind, at, slot));
        let shared: NodeEdgeList = edges.into_iter().collect();
        let bytes = 64 + shared.len() * size_of::<EdgeTarget>();
        self.store.hot().insert_ephemeral(
            h,
            Arc::new(NodeEdges(kind, at, slot, from_kind, shared)),
            bytes,
        );
    }

    #[inline]
    pub(crate) fn key_edges(&self, kind: u16, scope: u32, key: Sym) -> Arc<[Loc]> {
        let from = EdgeFrom::Key(scope, key);
        let fk = kind_tag(key);
        if !self.rel.has_key_edges(from.bucket_id(), kind, fk) {
            return Arc::from([]);
        }
        let h = hash(&(kind, scope, key));
        if let Some(hit) = self
            .store
            .hot()
            .get_ephemeral::<KeyEdges>(h)
            .filter(|e| e.0 == kind && e.1 == scope && e.2 == key)
        {
            return Arc::clone(&hit.3);
        }
        let locs: Arc<[Loc]> = self
            .rel
            .edges(&self.store, kind, from, 0, fk, u16::MAX)
            .into_iter()
            .map(|(loc, _)| loc)
            .collect();
        let bytes = 64 + locs.len() * size_of::<Loc>();
        self.store.hot().insert_ephemeral(
            h,
            Arc::new(KeyEdges(kind, scope, key, Arc::clone(&locs))),
            bytes,
        );
        locs
    }

    pub fn reset_memo_stats(&mut self, func_count: usize) {
        self.memo_stats
            .resize_with(func_count, || AtomicU64::new(0));
        for slot in &mut self.memo_stats {
            *slot.get_mut() = 0;
        }
    }

    pub fn clear_memo(&mut self) {
        self.store.hot().bump_phase_gen();
        for slot in &mut self.memo_stats {
            *slot.get_mut() = 0;
        }
    }

    #[inline]
    pub(crate) fn memo_get(&self, call_hash: u64) -> Option<Arc<MemoEntry>> {
        self.store.hot().get_ephemeral(call_hash)
    }

    #[inline]
    pub(crate) fn memo_put(&self, call_hash: u64, entry: Arc<MemoEntry>) {
        let bytes = entry.approx_bytes();
        self.store.hot().insert_ephemeral(call_hash, entry, bytes);
    }

    #[inline]
    pub(crate) fn subtree_get(&self, cache_key: u64) -> Option<Arc<SubtreeEntry>> {
        self.store.hot().get_ephemeral(cache_key)
    }

    #[inline]
    pub(crate) fn subtree_put(&self, cache_key: u64, entry: Arc<SubtreeEntry>) {
        let bytes = entry.approx_bytes();
        self.store.hot().insert_ephemeral(cache_key, entry, bytes);
    }

    #[inline]
    pub fn memo_admit(&self, func: u32) -> bool {
        if !self.store.hot().over_half_budget() {
            return true;
        }
        self.memo_stats.get(func as usize).is_none_or(|slot| {
            let raw = slot.load(Ordering::Relaxed);
            if raw & (1 << 56) != 0 {
                return true;
            }
            let mask = (1u64 << 28) - 1;
            let (hits, misses) = ((raw >> 28) & mask, raw & mask);
            misses < 256
                || hits * 8 >= misses
                || (slot.fetch_add(1u64 << 58, Ordering::Relaxed) >> 58) == 0
        })
    }

    #[inline]
    fn bump_memo_stat(&self, func: u32, hit: bool) {
        if let Some(slot) = self.memo_stats.get(func as usize) {
            let inc = if hit { 1u64 << 28 } else { 1 };
            let prev = slot.fetch_add(inc, Ordering::Relaxed);
            let mask = (1u64 << 28) - 1;
            let (hits, misses) = ((prev >> 28) & mask, prev & mask);
            if hits + misses + 1 >= 2048 {
                let _ = slot.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    let (ch, cm) = ((cur >> 28) & mask, cur & mask);
                    (ch + cm >= 2048)
                        .then_some((cur & !((1u64 << 56) - 1)) | ((ch >> 1) << 28) | (cm >> 1))
                });
            }
        }
    }

    #[inline]
    pub fn note_memo_hit(&self, func: u32) {
        self.bump_memo_stat(func, true);
    }

    #[inline]
    pub fn note_memo_miss(&self, func: u32) {
        self.bump_memo_stat(func, false);
    }

    #[inline]
    pub fn note_memo_cycle(&self, func: u32) {
        if let Some(slot) = self.memo_stats.get(func as usize) {
            slot.fetch_or(1 << 56, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn has_tags(&self, tree_id: u32) -> bool {
        self.tagged_trees.contains(&tree_id)
    }

    pub fn tree_tags(&self, tree_id: u32) -> Arc<TagMap> {
        self.load_hot(TAG_TAGS, tree_id, |map: &mut TagMap| tag_map_bytes(map))
    }

    #[inline]
    pub fn tag(&self, loc: Loc, key: Sym) -> Option<Val> {
        if !self.has_tags(loc.tree) {
            return None;
        }
        self.tree_tags(loc.tree).get(&(loc.node, key)).copied()
    }

    pub fn insert_tags(
        &mut self,
        tree_id: u32,
        entries: impl IntoIterator<Item = (u32, Sym, Val)>,
    ) -> bool {
        let mut iter = entries.into_iter().peekable();
        if iter.peek().is_none() {
            return false;
        }
        let mut map = if self.has_tags(tree_id) {
            (*self.tree_tags(tree_id)).clone()
        } else {
            TagMap::default()
        };
        let mut changed = false;
        for (node, key, val) in iter {
            changed |= map.insert((node, key), val) != Some(val);
        }
        if changed {
            let bytes = tag_map_bytes(&map);
            self.store
                .table_mut()
                .put(kv_u32(TAG_TAGS, tree_id).to_vec(), to_bytes(&map));
            self.tagged_trees.insert(tree_id);
            self.store
                .hot()
                .insert_persistent(u64::from(tree_id), Arc::new(map), bytes);
        }
        changed
    }

    pub fn clear_tree_tags(&mut self, tree_id: u32) {
        if self.tagged_trees.remove(&tree_id) {
            self.store
                .hot()
                .remove_persistent::<TagMap>(u64::from(tree_id));
            self.delete_if_present(&kv_u32(TAG_TAGS, tree_id));
        }
    }

    pub fn set_profiling(&mut self, on: bool) {
        self.store.set_profiling(on);
    }

    pub fn cache_snapshots(&self) -> Vec<CacheSnapshot> {
        vec![self.store.hot().snapshot()]
    }

    pub fn memory_snapshot(&self) -> MemorySnapshot {
        self.memory_snapshot_with(0)
    }

    pub fn memory_snapshot_with(&self, peak_wave_bytes: usize) -> MemorySnapshot {
        let snap = self.store.hot().snapshot();
        let tables = self.store.table_stats();
        let memtable_bytes = self.store.memtable_bytes();
        let sst_trailer_bytes: usize = tables
            .iter()
            .map(|t| t.live_ram_bytes)
            .sum::<usize>()
            .saturating_sub(memtable_bytes);
        let item_names: usize = self.items.iter().map(|i| i.name.capacity()).sum();
        let dirty_bytes: usize = {
            let guard = self.dirty_strings.lock().unwrap_or_else(|e| e.into_inner());
            map_bytes(&guard) + guard.values().map(|s| s.len() + 32).sum::<usize>()
        };
        let session_meta_bytes = cap_bytes(&self.items)
            + item_names
            + map_bytes(&self.name_map)
            + self.name_map.keys().map(String::capacity).sum::<usize>()
            + self.tagged_trees.capacity() * size_of::<u32>()
            + cap_bytes(&self.memo_stats)
            + dirty_bytes;
        MemorySnapshot {
            caches: [(snap.name, snap.live_bytes)].into_iter().collect(),
            hot_by_type: self.store.hot().bytes_by_type(),
            memtable_bytes,
            sst_trailer_bytes,
            rel_bytes: self.rel.approx_bytes(),
            session_meta_bytes,
            peak_wave_bytes,
            sst_levels: self.store.sst_levels(),
            tables,
            rel_versions: self.rel.versions.len(),
            rel_edge_vers: self.rel.edge_vers.len(),
            live_edges: self.rel.live_edges,
            trees: self.items.iter().filter(|item| item.alive).count(),
        }
    }

    pub fn new(bits: Arc<[Sym]>, long_strings: &[(Sym, Box<str>)]) -> Self {
        let session = Self {
            bits,
            ..Default::default()
        };
        session.register_long_strings(long_strings);
        session
    }

    pub fn open_or_create(
        dir: &Path,
        bits: Arc<[Sym]>,
        long_strings: &[(Sym, Box<str>)],
        program_hash: u64,
        budget: MemoryBudget,
    ) -> io::Result<Self> {
        if Store::exists(dir) {
            let store = Store::open_or_create(dir, budget)?;
            if store.manifest().tag == program_hash
                && let Some(loaded) = store
                    .table()
                    .get_with(META_SESSION_KEY, from_bytes::<StoredMeta>)?
            {
                let (loaded_bits, mut items, phase_limit, completed_phase, rel, tagged_trees) =
                    loaded?;
                let mut session = Self::from_store(store, loaded_bits);
                for (pos, item) in items.iter_mut().enumerate() {
                    if !item.name.is_empty() {
                        item.name_sym = Sym::from_str(&item.name);
                        session.name_map.insert(item.name.clone(), pos as u32);
                    }
                }
                session.items = items;
                session.rel = rel;
                session.completed_phase = completed_phase as usize;
                session.phase_limit = phase_limit;
                session.tagged_trees = tagged_trees;
                return Ok(session);
            }
        }
        let mut store = Store::create_fresh(dir, budget)?;
        store.manifest_mut().tag = program_hash;
        let session = Self::from_store(store, bits);
        session.register_long_strings(long_strings);
        Ok(session)
    }

    fn cache_sym(&self, sym: Sym, arc: Arc<str>) -> Arc<str> {
        let bytes = arc.len() + 64;
        self.store.hot().insert_persistent(
            sym_hash(sym),
            Arc::new(SymEntry(sym, Arc::clone(&arc))),
            bytes,
        );
        arc
    }

    fn record_long(&self, sym: Sym, text: &str) {
        if sym.is_inline()
            || self
                .store
                .hot()
                .get_persistent::<SymEntry>(sym_hash(sym))
                .is_some_and(|entry| entry.0 == sym)
        {
            return;
        }
        let arc: Arc<str> = Arc::from(text);
        self.dirty_strings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(sym)
            .or_insert_with(|| Arc::clone(&arc));
        self.cache_sym(sym, arc);
    }

    #[inline]
    pub fn intern(&self, text: &str) -> Sym {
        let sym = Sym::from_str(text);
        self.record_long(sym, text);
        sym
    }

    pub fn register_long_strings(&self, pairs: &[(Sym, Box<str>)]) {
        for (sym, text) in pairs {
            self.record_long(*sym, text);
        }
    }

    #[inline]
    pub fn resolve(&self, sym: Sym) -> SymStr {
        if let Some(inline) = sym.decode_inline() {
            return inline;
        }
        if let Some(entry) = self
            .store
            .hot()
            .get_persistent::<SymEntry>(sym_hash(sym))
            .filter(|entry| entry.0 == sym)
        {
            return SymStr::Shared(Arc::clone(&entry.1));
        }
        if let Some(arc) = self
            .dirty_strings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&sym)
            .cloned()
        {
            return SymStr::Shared(self.cache_sym(sym, arc));
        }
        let key = kv_sym(sym);
        let Some(arc) = self
            .store
            .table()
            .get_with(&key, |raw| {
                Arc::<str>::from(std::str::from_utf8(raw).unwrap_or(""))
            })
            .expect("strings get")
        else {
            return SymStr::EMPTY;
        };
        SymStr::Shared(self.cache_sym(sym, arc))
    }

    fn flush_dirty_strings(&mut self) {
        let dirty = std::mem::take(
            self.dirty_strings
                .get_mut()
                .unwrap_or_else(|e| e.into_inner()),
        );
        if !dirty.is_empty() {
            let kv = self.store.table_mut();
            for (sym, text) in dirty {
                kv.put(kv_sym(sym).to_vec(), text.as_bytes().to_vec());
            }
        }
    }

    pub fn flush_if_over_budget(&mut self) -> io::Result<Vec<SstOp>> {
        self.flush_dirty_strings();
        self.store.flush_if_over_budget()
    }

    pub fn save(&mut self, program_hash: u64, signals: &Signals) -> io::Result<()> {
        self.clear_memo();
        self.flush_dirty_strings();
        self.store.hot().clear();
        let meta = to_bytes(&(
            &*self.bits,
            &self.items,
            self.phase_limit,
            self.completed_phase as u32,
            &self.rel,
            &self.tagged_trees,
        ));
        let files: Vec<_> = self
            .items
            .iter()
            .filter(|i| i.alive && !i.name.is_empty())
            .map(|i| (i.name.clone(), i.fingerprint))
            .collect();
        let kv = self.store.table_mut();
        kv.put(META_SESSION_KEY.to_vec(), meta);
        kv.put(META_FILES_KEY.to_vec(), to_bytes(&files));
        self.store.manifest_mut().tag = program_hash;
        for op in self.store.flush_all()? {
            signals.send(Event::SstOp(op));
        }
        Ok(())
    }

    pub fn read_file_list(dir: &Path, program_hash: u64) -> io::Result<Vec<(String, Fingerprint)>> {
        let manifest = Store::read_manifest(dir)?;
        if manifest.tag != program_hash {
            return Err(invalid("snapshot program hash mismatch"));
        }
        let bytes = Store::read_persisted(dir, &manifest, META_FILES_KEY)?
            .ok_or_else(|| invalid("missing snapshot file list"))?;
        from_bytes(&bytes)
    }

    fn load_hot<V: Default + for<'de> Deserialize<'de> + Send + Sync + 'static>(
        &self,
        tag: u8,
        id: u32,
        prep: impl FnOnce(&mut V) -> usize,
    ) -> Arc<V> {
        let key = u64::from(id);
        if let Some(cached) = self.store.hot().get_persistent::<V>(key) {
            return cached;
        }
        let mut val: V = self
            .store
            .table()
            .get_with(&kv_u32(tag, id), from_bytes)
            .expect("row get")
            .map(|r| r.expect("decode row"))
            .unwrap_or_default();
        let bytes = prep(&mut val);
        let arc = Arc::new(val);
        self.store
            .hot()
            .insert_persistent(key, Arc::clone(&arc), bytes);
        arc
    }

    pub fn tree(&self, id: u32) -> Arc<Tree> {
        self.load_hot(TAG_TREE, id, |tree: &mut Tree| {
            tree.bits = self.bits.clone();
            tree.rebuild_cache();
            size_of::<Tree>() + tree.hot_bytes()
        })
    }

    pub fn cold(&self, tree_id: u32) -> Arc<ColdData> {
        self.load_hot(TAG_COLD, tree_id, |cold: &mut ColdData| cold.approx_bytes())
    }

    fn init_item_meta(
        &mut self,
        id: u32,
        name: &str,
        set: Sym,
        scope: u32,
        fingerprint: Fingerprint,
    ) {
        let name_sym = self.intern(name);
        if !name.is_empty() {
            self.name_map.insert(name.to_owned(), id);
        }
        let item = &mut self.items[id as usize];
        *item = TreeMeta {
            name: name.to_owned(),
            name_sym,
            set,
            scope,
            version: item.version + 1,
            alive: true,
            fingerprint,
            ..Default::default()
        };
    }

    pub fn reserve_item(
        &mut self,
        name: &str,
        set: Sym,
        scope: u32,
        fingerprint: Fingerprint,
    ) -> u32 {
        if let Some(&id) = self.name_map.get(name) {
            self.init_item_meta(id, name, set, scope, fingerprint);
            return id;
        }
        let id = self.items.len() as u32;
        self.items.push(TreeMeta {
            set,
            scope,
            ..Default::default()
        });
        self.init_item_meta(id, name, set, scope, fingerprint);
        self.bump_tree(id);
        id
    }

    pub fn set_item_meta(&mut self, id: u32, set: Sym, scope: u32, invalidate: bool) {
        let (prev_set, prev_scope) = (self.items[id as usize].set, self.items[id as usize].scope);
        if prev_set == set && prev_scope == scope {
            return;
        }
        if invalidate {
            self.invalidate_trees(&FxHashSet::from_iter([id]));
        }
        (self.items[id as usize].set, self.items[id as usize].scope) = (set, scope);
    }

    pub fn ensure_program(&mut self, bits: &Arc<[Sym]>, long_strings: &[(Sym, Box<str>)]) {
        if self.bits.is_empty() && !bits.is_empty() {
            self.bits = Arc::clone(bits);
            self.register_long_strings(long_strings);
        }
    }

    pub fn commit_prepared_batch(
        &mut self,
        cold_sync: bool,
        items: impl IntoIterator<Item = (u32, Sym, u32, PreparedTree)>,
    ) {
        let mut deltas = Vec::new();
        for (id, set, scope, prep) in items {
            self.set_item_meta(id, set, scope, false);
            if !prep.edges.0.is_empty() || prep.local_deps.is_some() {
                self.write_local_edges(id, prep.edges, cold_sync, &mut deltas);
            }
            self.store_encoded_tree(
                id,
                prep.tree,
                prep.tree_encoded,
                Some(prep.cold_encoded),
                prep.local_deps,
            );
        }
        if !deltas.is_empty() {
            self.commit_edges(&deltas, cold_sync)
                .expect("commit local edges");
        }
        let _ = self.flush_if_over_budget();
    }

    fn store_encoded_tree(
        &mut self,
        id: u32,
        mut tree: Tree,
        tree_encoded: Vec<u8>,
        cold_encoded: Option<Vec<u8>>,
        local_deps: Option<Vec<u8>>,
    ) {
        if !tree.long_strings.is_empty() {
            let drained = std::mem::take(&mut tree.long_strings);
            self.register_long_strings(&drained);
        }
        if let Some(meta) = self.items.get_mut(id as usize) {
            (meta.root, meta.nodes, meta.has_mounts) =
                (tree.root, tree.nodes.len() as u32, !tree.mounts.is_empty());
            if local_deps.is_some() {
                meta.local_done = true;
            }
        }
        let tree_bytes = size_of::<Tree>() + tree.hot_bytes();
        self.store
            .table_mut()
            .put(kv_u32(TAG_TREE, id).to_vec(), tree_encoded);
        self.store
            .hot()
            .insert_persistent(u64::from(id), Arc::new(tree), tree_bytes);
        if let Some(cold_encoded) = cold_encoded {
            self.store
                .table_mut()
                .put(kv_u32(TAG_COLD, id).to_vec(), cold_encoded);
            self.store
                .hot()
                .remove_persistent::<ColdData>(u64::from(id));
        }
        if let Some(d_bytes) = local_deps {
            self.store
                .table_mut()
                .put(kv_phase_item(TAG_DEPS, 0, id).to_vec(), d_bytes);
        }
    }

    pub fn store_frozen_tree(
        &mut self,
        id: u32,
        tree: Tree,
        cold: Option<ColdData>,
        local_deps: Option<Vec<u8>>,
    ) {
        let tree_encoded = to_bytes(&tree);
        let cold_encoded = cold.as_ref().map(to_bytes);
        self.store_encoded_tree(id, tree, tree_encoded, cold_encoded, local_deps);
    }

    fn delete_if_present(&mut self, key: &[u8]) {
        let kv = self.store.table_mut();
        if kv.contains_key(key).expect("contains_key") {
            kv.delete(key.to_vec());
        }
    }

    fn write_local_edges(
        &mut self,
        item: u32,
        edges: PreparedEdges,
        cold: bool,
        deltas: &mut Vec<(Edge, bool)>,
    ) {
        self.phase_limit = self.phase_limit.max(1);
        rel::diff_prepared(self.store.table_mut(), 0, item, edges, cold, deltas)
            .expect("diff edges");
    }

    pub(crate) fn write_item(
        &mut self,
        phase: u16,
        item: u32,
        cold: bool,
        (d_bytes, out, edges): (Vec<u8>, Vec<u8>, PreparedEdges),
        deltas: &mut Vec<(Edge, bool)>,
    ) {
        self.phase_limit = self.phase_limit.max(phase.saturating_add(1));
        let kv = self.store.table_mut();
        kv.put(kv_phase_item(TAG_DEPS, phase, item).to_vec(), d_bytes);
        let o_key = kv_phase_item(TAG_OUT, phase, item);
        if !out.is_empty() || (!cold && kv.contains_key(&o_key).expect("contains_key")) {
            kv.write_mem(o_key.to_vec(), (!out.is_empty()).then_some(out));
        }
        rel::diff_prepared(kv, phase, item, edges, cold, deltas).expect("diff edges");
    }

    pub fn item_is_stale(&self, phase: u16, item_id: u32) -> bool {
        self.store
            .table()
            .get_with(&kv_phase_item(TAG_DEPS, phase, item_id), |bytes| {
                decode_deps(bytes)
                    .is_none_or(|deps| deps.into_iter().any(|(k, v)| self.rel.version(k) != v))
            })
            .expect("deps get")
            .unwrap_or(true)
    }

    pub fn aborted(&self) -> bool {
        self.cfg
            .abort
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
    }

    pub fn is_empty(&self) -> bool {
        self.items.iter().all(|item| !item.alive)
    }

    pub fn item_id(&self, name: &str) -> Option<u32> {
        self.name_map.get(name).copied()
    }

    pub fn stale(&self, name: &str, print: Fingerprint) -> bool {
        self.name_map.get(name).is_none_or(|&id| {
            !self.items[id as usize].alive || self.items[id as usize].fingerprint != print
        })
    }

    pub fn alive_names(&self) -> impl Iterator<Item = &str> {
        self.items
            .iter()
            .filter(|item| item.alive && !item.name.is_empty())
            .map(|item| item.name.as_str())
    }

    pub fn set_members<'a>(
        &'a self,
        set: Sym,
        sees: &'a [u32],
    ) -> impl Iterator<Item = (u32, u32, u32)> + 'a {
        self.items
            .iter()
            .enumerate()
            .filter(move |(_, meta)| meta.alive && meta.set == set && sees.contains(&meta.scope))
            .map(|(pos, meta)| (pos as u32, meta.root, meta.version))
    }

    fn bump_tree(&mut self, id: u32) {
        self.completed_phase = 0;
        self.clear_memo();
        self.rel.bump(DepKey::Source(id));
        self.rel.bump(DepKey::Tree(id));
    }

    pub fn put_tree(
        &mut self,
        id: Option<u32>,
        name: &str,
        mut tree: Tree,
        set: Sym,
        scope: u32,
        fingerprint: Fingerprint,
    ) -> u32 {
        let id = match id {
            Some(id) => {
                self.invalidate_trees(&FxHashSet::from_iter([id]));
                self.init_item_meta(id, name, set, scope, fingerprint);
                id
            }
            None => self.reserve_item(name, set, scope, fingerprint),
        };
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, ROOT, TRUE);
        tree.rebuild_cache();
        let cold = tree.cold.take().unwrap_or_default();
        self.store_frozen_tree(id, tree, Some(cold), None);
        id
    }

    pub fn invalidate_trees(&mut self, trees: &FxHashSet<u32>) {
        if trees.is_empty() {
            return;
        }
        for (phase, owner) in self
            .rel
            .retract_trees(&mut self.store, trees)
            .expect("retract trees")
        {
            self.delete_if_present(&kv_phase_item(TAG_DEPS, phase, owner));
        }
        for phase in 0..self.phase_limit {
            for &id in trees {
                self.delete_if_present(&kv_phase_item(TAG_DEPS, phase, id));
                self.delete_if_present(&kv_phase_item(TAG_OUT, phase, id));
            }
        }
        for &id in trees {
            self.clear_tree_tags(id);
            self.items[id as usize].local_done = false;
            self.bump_tree(id);
        }
    }

    pub fn mark_removed_trees(&mut self, ids: &[u32]) {
        if ids.is_empty() {
            return;
        }
        for &id in ids {
            let meta = &mut self.items[id as usize];
            (
                meta.alive,
                meta.version,
                meta.root,
                meta.nodes,
                meta.has_mounts,
            ) = (false, meta.version + 1, 0, 0, false);
            self.clear_tree_tags(id);
            self.store.hot().remove_persistent::<Tree>(u64::from(id));
            self.store
                .hot()
                .remove_persistent::<ColdData>(u64::from(id));
            self.delete_if_present(&kv_u32(TAG_TREE, id));
            self.delete_if_present(&kv_u32(TAG_COLD, id));
        }
        self.rel.prune_trees(&ids.iter().copied().collect());
    }

    pub fn remove_tree(&mut self, id: u32) {
        self.invalidate_trees(&FxHashSet::from_iter([id]));
        self.mark_removed_trees(&[id]);
    }
}

fn for_each_store_output(
    store: &Store,
    items: &[TreeMeta],
    mut f: impl FnMut(u16, u32, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    store.table().for_each_prefix(&[TAG_OUT], |key, val| {
        if key.len() == 7 && !val.is_empty() {
            let phase = u16::from_be_bytes(key[1..3].try_into().expect("phase"));
            let item_id = u32::from_be_bytes(key[3..7].try_into().expect("item"));
            if items.get(item_id as usize).is_some_and(|entry| entry.alive) {
                f(phase, item_id, val)?;
            }
        }
        Ok(())
    })
}
