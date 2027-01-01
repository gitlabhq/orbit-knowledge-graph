pub mod rel;

use std::io;
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::symbols::{ROOT, Sym, SymStr};
use crate::base::val::{Loc, TRUE, Val, Vals};
use crate::base::{Cache, cap_bytes};
use crate::program::Program;
use crate::session::rel::{
    EDGES_PREFIX, EDGES_TABLE, KV_TABLE, PreparedEdges, kv_phase_item, kv_u32,
};
use crate::sink::{CacheSnapshot, Event, MemorySnapshot, Signals};
use crate::sst::{
    LsmTable, MemoryBudget, SstOp, SstStore, TableProfile, from_bytes, invalid, to_bytes,
};
use crate::tree::{ColdData, TagMap, Tree};

pub use rel::{DepKey, Edge, Rel, kind_tag};

static NEXT_SESSION_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
pub struct Tags {
    by_tree: FxHashMap<u32, TagMap>,
    dirty: FxHashSet<u32>,
}

impl Tags {
    #[inline]
    pub fn get(&self, loc: Loc, key: Sym) -> Option<Val> {
        self.by_tree
            .get(&loc.tree)
            .and_then(|m| m.get(&(loc.node, key)).copied())
    }

    pub fn insert(&mut self, loc: Loc, key: Sym, val: Val) -> bool {
        if self
            .by_tree
            .entry(loc.tree)
            .or_default()
            .insert((loc.node, key), val)
            != Some(val)
        {
            self.dirty.insert(loc.tree);
            true
        } else {
            false
        }
    }

    pub fn clear_tree(&mut self, tree_id: u32) {
        self.by_tree.remove(&tree_id);
        self.dirty.remove(&tree_id);
    }

    pub fn bytes(&self) -> usize {
        self.by_tree
            .values()
            .map(|m| m.capacity() * (size_of::<(u32, Sym, Val)>() + 1))
            .sum()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MemoKey {
    pub func: u32,
    pub scope: u32,
    pub phase: u16,
    pub batch: bool,
    pub single: bool,
    pub args: SmallVec<[Val; 2]>,
}

pub struct MemoDeps {
    pub deps: Box<[DepKey]>,
    pub children: Box<[Arc<MemoDeps>]>,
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

pub struct MemoEntry {
    pub key: MemoKey,
    pub vals: Box<[Val]>,
    pub deps: Arc<MemoDeps>,
}

impl MemoEntry {
    pub(crate) fn approx_bytes(&self) -> usize {
        let spill =
            usize::from(self.key.args.spilled()) * self.key.args.capacity() * size_of::<Val>();
        size_of::<Self>()
            + size_of::<MemoDeps>()
            + 32
            + spill
            + self.vals.len() * size_of::<Val>()
            + self.deps.deps.len() * size_of::<DepKey>()
            + self.deps.children.len() * size_of::<Arc<MemoDeps>>()
    }
}

pub struct SubtreeEntry {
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
        size_of::<Self>()
            + size_of::<MemoDeps>()
            + bucket_bytes
            + self.deps.deps.len() * size_of::<DepKey>()
            + self.deps.children.len() * size_of::<Arc<MemoDeps>>()
            + 64
    }
}

const TREES_TABLE: &str = "trees";
const COLD_TABLE: &str = "cold";
const META_SESSION_KEY: &str = "session";
const META_FILES_KEY: &str = "files";

fn kv_sym(sym: Sym) -> [u8; 17] {
    let mut key = [0u8; 17];
    key[0] = b'S';
    key[1..17].copy_from_slice(&sym.to_be_bytes());
    key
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

fn spill_cache<K: Copy + Eq + std::hash::Hash + Send, V: ?Sized + Send + Sync, const S: usize>(
    cache: &mut Cache<K, V, S>,
    store: &mut SstStore,
    table: &str,
    all_dirty: bool,
    encode: impl Fn((K, Arc<V>)) -> (Vec<u8>, Vec<u8>) + Sync,
) -> io::Result<()> {
    let entries = cache.drain_dirty(all_dirty);
    if entries.is_empty() {
        return Ok(());
    }
    let encoded: Vec<_> = if entries.len() >= 16 {
        entries.into_par_iter().map(&encode).collect()
    } else {
        entries.into_iter().map(&encode).collect()
    };
    let tbl = store.table(table, TableProfile::default())?;
    for (k, v) in encoded {
        tbl.put(k, v);
    }
    Ok(())
}

type StoredMeta = (Arc<[Sym]>, Vec<TreeMeta>, u16, Rel, Vec<u32>);

fn load_row<V: for<'de> Deserialize<'de>>(store: &SstStore, table: &str, key: &[u8]) -> Option<V> {
    store
        .get_table(table)?
        .get_with(key, from_bytes)
        .expect("row get")
        .map(|r| r.expect("decode row"))
}

fn cold_bytes(cold: &ColdData) -> usize {
    cold.source.len() + cap_bytes(&cold.spans) + 64
}

pub struct Session {
    pub id: u64,
    pub items: Vec<TreeMeta>,
    pub rel: Rel,
    pub tags: Tags,
    pub memo: Cache<u64, MemoEntry, 256>,
    pub subtrees: Cache<u64, SubtreeEntry, 128>,
    pub memo_stats: Vec<AtomicU64>,
    pub bits: Arc<[Sym]>,
    pub store: SstStore,
    pub completed_phase: usize,
    pub cfg: Config,
    strings: Cache<Sym, str, 256>,
    trees: Cache<u32, Tree, 256>,
    cold: Cache<u32, ColdData, 64>,
    pub(crate) name_map: FxHashMap<String, u32>,
    pub(crate) phase_limit: u16,
    pub(crate) scope_groups: Vec<u32>,
}

impl Default for Session {
    fn default() -> Self {
        Self::from_store(SstStore::in_memory(MemoryBudget::default()), Arc::default())
            .expect("in-memory tables")
    }
}

impl Session {
    fn from_store(mut store: SstStore, bits: Arc<[Sym]>) -> io::Result<Self> {
        store.table(EDGES_TABLE, TableProfile::prefix(EDGES_PREFIX))?;
        for t in [TREES_TABLE, COLD_TABLE, KV_TABLE] {
            store.table(t, TableProfile::default())?;
        }
        let budget = *store.budget();
        Ok(Self {
            id: NEXT_SESSION_ID.fetch_add(1, Ordering::Relaxed),
            items: Vec::new(),
            rel: Rel::default(),
            tags: Tags::default(),
            memo: Cache::new(budget.share(15)),
            subtrees: Cache::new(budget.share(12)),
            memo_stats: Vec::new(),
            bits,
            store,
            completed_phase: 0,
            cfg: Config::default(),
            strings: Cache::new(budget.share(5)),
            trees: Cache::new(budget.share(40)),
            cold: Cache::new(budget.share(13)),
            name_map: FxHashMap::default(),
            phase_limit: 0,
            scope_groups: Vec::new(),
        })
    }

    pub fn into_store(mut self) -> (Vec<TreeMeta>, SstStore) {
        self.memo.clear();
        self.subtrees.clear();
        self.memo_stats.clear();
        self.trees.clear();
        self.cold.clear();
        self.strings.clear();
        self.tags = Tags::default();
        self.rel = Rel::default();
        self.name_map = FxHashMap::default();
        self.store.release_for_export();
        (self.items, self.store)
    }

    pub fn reset_memo_stats(&mut self, func_count: usize) {
        self.memo_stats
            .resize_with(func_count, || AtomicU64::new(0));
        for slot in &mut self.memo_stats {
            *slot.get_mut() = 0;
        }
    }

    pub fn clear_memo(&mut self) {
        self.memo.clear();
        self.subtrees.clear();
        for slot in &mut self.memo_stats {
            *slot.get_mut() = 0;
        }
    }

    #[inline]
    pub fn memo_admit(&self, func: u32) -> bool {
        if !self.memo.over_half_budget() {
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

    pub fn set_scope_groups(&mut self, program: &Program) {
        self.scope_groups = (0..program.scope_sees.len() as u32)
            .map(|s| program.scope_group(s))
            .collect();
    }

    #[inline]
    pub fn scope_group(&self, scope: u32) -> u32 {
        self.scope_groups.get(scope as usize).copied().unwrap_or(0)
    }

    pub(crate) fn bump_set(&mut self, set: Sym, scope: u32) {
        let g = self.scope_group(scope);
        self.rel.bump(DepKey::Set(set, g));
        if g != 0 {
            self.rel.bump(DepKey::Set(set, 0));
        } else if !self.scope_groups.is_empty() {
            let mut seen = FxHashSet::default();
            for &other in &self.scope_groups {
                if other != 0 && seen.insert(other) {
                    self.rel.bump(DepKey::Set(set, other));
                }
            }
        }
    }

    pub fn set_profiling(&self, on: bool) {
        self.trees.set_profiling(on);
        self.cold.set_profiling(on);
        self.memo.set_profiling(on);
        self.subtrees.set_profiling(on);
        self.strings.set_profiling(on);
        self.store.block_cache().set_profiling(on);
    }

    pub fn cache_snapshots(&self) -> Vec<CacheSnapshot> {
        vec![
            self.trees.snapshot("trees"),
            self.cold.snapshot("cold"),
            self.memo.snapshot("memo"),
            self.subtrees.snapshot("subtrees"),
            self.strings.snapshot("strings"),
            self.store.block_cache().snapshot("blocks"),
        ]
    }

    pub fn memory_snapshot(&self) -> MemorySnapshot {
        MemorySnapshot {
            caches: self
                .cache_snapshots()
                .into_iter()
                .map(|c| (c.name, c.live_bytes))
                .collect(),
            memtable_bytes: self.store.memtable_bytes(),
            sst_levels: self.store.sst_levels(),
            rel_versions: self.rel.versions.len(),
            rel_edge_vers: self.rel.edge_vers.len(),
            live_edges: self.rel.live_edges,
            trees: self.items.iter().filter(|i| i.alive).count(),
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
        if dir.join("MANIFEST").exists() {
            let mut store = SstStore::open_or_create(dir, budget)?;
            if store.manifest().program_hash == program_hash
                && let Some(meta_bytes) = store.manifest_mut().meta.remove(META_SESSION_KEY)
            {
                store.manifest_mut().meta.remove(META_FILES_KEY);
                let (loaded_bits, mut items, phase_limit, rel, scope_groups): StoredMeta =
                    from_bytes(&meta_bytes)?;
                let completed_phase = store.manifest().completed_phase as usize;
                let mut session = Self::from_store(store, loaded_bits)?;
                for (pos, item) in items.iter_mut().enumerate() {
                    if !item.name.is_empty() {
                        item.name_sym = Sym::from_str(&item.name);
                        session.name_map.insert(item.name.clone(), pos as u32);
                    }
                }
                if let Some(kv) = session.store.get_table(KV_TABLE) {
                    kv.for_each_prefix(b"T", |key, val| {
                        if key.len() == 5
                            && let Ok(map) = from_bytes::<TagMap>(val)
                        {
                            session.tags.by_tree.insert(
                                u32::from_be_bytes(key[1..5].try_into().expect("tree")),
                                map,
                            );
                        }
                        Ok(())
                    })?;
                }
                (
                    session.items,
                    session.rel,
                    session.completed_phase,
                    session.phase_limit,
                    session.scope_groups,
                ) = (items, rel, completed_phase, phase_limit, scope_groups);
                return Ok(session);
            }
        }
        let mut store = SstStore::create_fresh(dir, budget)?;
        store.manifest_mut().program_hash = program_hash;
        let session = Self::from_store(store, bits)?;
        session.register_long_strings(long_strings);
        Ok(session)
    }

    fn record_long(&self, sym: Sym, text: &str) {
        if !sym.is_inline() && !self.strings.contains(sym) {
            let arc: Arc<str> = Arc::from(text);
            let bytes = arc.len() + 64;
            self.strings.insert_dirty(sym, arc, bytes, false);
        }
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
        if let Some(found) = self.strings.get(sym) {
            return SymStr::Shared(found);
        }
        let key = kv_sym(sym);
        let Some(arc) = self.store.get_table(KV_TABLE).and_then(|tbl| {
            tbl.get_with(&key, |raw| {
                Arc::<str>::from(std::str::from_utf8(raw).unwrap_or(""))
            })
            .expect("strings get")
        }) else {
            return SymStr::EMPTY;
        };
        let bytes = arc.len() + 64;
        SymStr::Shared(self.strings.insert_clean(sym, arc, bytes))
    }

    fn spill_all(&mut self, all: bool) -> io::Result<()> {
        fn enc<V: Serialize>((id, v): (u32, Arc<V>)) -> (Vec<u8>, Vec<u8>) {
            (id.to_be_bytes().to_vec(), to_bytes(&*v))
        }
        spill_cache(
            &mut self.strings,
            &mut self.store,
            KV_TABLE,
            all,
            |(s, t)| (kv_sym(s).to_vec(), t.as_bytes().to_vec()),
        )?;
        spill_cache(&mut self.trees, &mut self.store, TREES_TABLE, all, enc)?;
        spill_cache(&mut self.cold, &mut self.store, COLD_TABLE, all, enc)
    }

    pub fn flush_if_over_budget(&mut self) -> io::Result<Vec<SstOp>> {
        self.spill_all(false)?;
        self.store.flush_if_over_budget()
    }

    pub fn save(&mut self, program_hash: u64, signals: &Signals) -> io::Result<()> {
        self.memo.clear();
        let dirty_tags: Vec<u32> = self.tags.dirty.drain().collect();
        if !dirty_tags.is_empty() {
            let kv = self.store.table(KV_TABLE, TableProfile::default())?;
            for id in dirty_tags {
                let key = kv_u32(b'T', id).to_vec();
                match self.tags.by_tree.get(&id) {
                    Some(map) if !map.is_empty() => kv.put(key, to_bytes(map)),
                    _ => kv.delete(key),
                }
            }
        }
        self.spill_all(true)?;
        self.strings.clear();
        self.trees.clear();
        self.cold.clear();
        let meta_bytes = to_bytes(&(
            &*self.bits,
            &self.items,
            self.phase_limit,
            &self.rel,
            &self.scope_groups,
        ));
        let file_list: Vec<_> = self
            .items
            .iter()
            .filter(|m| m.alive && !m.name.is_empty())
            .map(|m| (m.name.clone(), m.fingerprint))
            .collect();
        let manifest = self.store.manifest_mut();
        manifest.program_hash = program_hash;
        manifest.completed_phase = self.completed_phase as u32;
        manifest
            .meta
            .insert(META_SESSION_KEY.to_owned(), meta_bytes);
        manifest
            .meta
            .insert(META_FILES_KEY.to_owned(), to_bytes(&file_list));
        for op in self.store.flush_all()? {
            signals.send(Event::SstOp(op));
        }
        self.store.manifest_mut().meta.clear();
        Ok(())
    }

    pub fn read_file_list(dir: &Path, program_hash: u64) -> io::Result<Vec<(String, Fingerprint)>> {
        let manifest = SstStore::read_manifest(dir)?;
        if manifest.program_hash != program_hash {
            return Err(invalid("snapshot program hash mismatch"));
        }
        from_bytes(
            manifest
                .meta
                .get(META_FILES_KEY)
                .ok_or_else(|| invalid("missing snapshot file list"))?,
        )
    }

    fn load_cached<V: Default + for<'de> Deserialize<'de>, const S: usize>(
        &self,
        cache: &Cache<u32, V, S>,
        table: &str,
        id: u32,
        prep: impl FnOnce(&mut V) -> usize,
    ) -> Arc<V> {
        if let Some(cached) = cache.get(id) {
            return cached;
        }
        let mut val: V = load_row(&self.store, table, &id.to_be_bytes()).unwrap_or_default();
        let bytes = prep(&mut val);
        cache.insert_clean(id, Arc::new(val), bytes)
    }

    pub fn tree(&self, id: u32) -> Arc<Tree> {
        self.load_cached(&self.trees, TREES_TABLE, id, |t| {
            t.bits = self.bits.clone();
            t.rebuild_cache();
            size_of::<Tree>() + t.hot_bytes()
        })
    }

    pub fn cold(&self, tree_id: u32) -> Arc<ColdData> {
        self.load_cached(&self.cold, COLD_TABLE, tree_id, |d| cold_bytes(d))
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
        let (ps, psc, pa) = (
            self.items[id as usize].set,
            self.items[id as usize].scope,
            self.items[id as usize].alive,
        );
        if ps != set || psc != scope {
            if pa {
                self.bump_set(ps, psc);
            }
            self.bump_set(set, scope);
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
        self.bump_tree(id, set);
        id
    }

    pub fn set_item_meta(&mut self, id: u32, set: Sym, scope: u32, invalidate: bool) {
        let (ps, psc) = (self.items[id as usize].set, self.items[id as usize].scope);
        if ps == set && psc == scope {
            return;
        }
        if invalidate {
            self.invalidate_trees(&FxHashSet::from_iter([id]));
        } else {
            self.bump_set(ps, psc);
        }
        (self.items[id as usize].set, self.items[id as usize].scope) = (set, scope);
        self.bump_set(set, scope);
    }

    pub fn store_frozen_tree(
        &mut self,
        id: u32,
        mut tree: Tree,
        cold: Option<ColdData>,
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
        self.trees
            .insert_dirty(id, Arc::new(tree), tree_bytes, true);
        if let Some(cold) = cold {
            let b = cold_bytes(&cold);
            self.cold.insert_dirty(id, Arc::new(cold), b, true);
        }
        if let Some(d_bytes) = local_deps {
            self.table(KV_TABLE)
                .put(kv_phase_item(b'D', 0, id).to_vec(), d_bytes);
        }
    }

    fn table(&mut self, name: &str) -> &mut LsmTable {
        self.store
            .table(name, TableProfile::default())
            .expect("table")
    }

    fn delete_if_present(&mut self, table: &str, key: &[u8]) {
        let tbl = self.table(table);
        if tbl.contains_key(key).expect("contains_key") {
            tbl.delete(key.to_vec());
        }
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
        let kv = self.table(KV_TABLE);
        kv.put(kv_phase_item(b'D', phase, item).to_vec(), d_bytes);
        let o_key = kv_phase_item(b'O', phase, item);
        if !out.is_empty() || (!cold && kv.contains_key(&o_key).expect("contains_key")) {
            kv.write_mem(o_key.to_vec(), (!out.is_empty()).then_some(out));
        }
        rel::diff_prepared(kv, phase, item, edges, cold, deltas).expect("diff edges");
    }

    pub fn item_is_stale(&self, phase: u16, item_id: u32) -> bool {
        let Some(tbl) = self.store.get_table(KV_TABLE) else {
            return true;
        };
        tbl.get_with(&kv_phase_item(b'D', phase, item_id), |bytes| {
            lz4_flex::decompress_size_prepended(bytes)
                .ok()
                .and_then(|raw| from_bytes::<Vec<(DepKey, u32)>>(&raw).ok())
                .is_none_or(|deps| deps.into_iter().any(|(k, v)| self.rel.version(k) != v))
        })
        .expect("deps get")
        .unwrap_or(true)
    }

    pub fn aborted(&self) -> bool {
        self.cfg
            .abort
            .as_ref()
            .is_some_and(|f| f.load(Ordering::Relaxed))
    }
    pub fn is_empty(&self) -> bool {
        self.items.iter().all(|i| !i.alive)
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
            .filter(|i| i.alive && !i.name.is_empty())
            .map(|i| i.name.as_str())
    }
    pub fn set_members<'a>(
        &'a self,
        set: Sym,
        sees: &'a [u32],
    ) -> impl Iterator<Item = (u32, u32, u32)> + 'a {
        self.items
            .iter()
            .enumerate()
            .filter(move |(_, m)| m.alive && m.set == set && sees.contains(&m.scope))
            .map(|(pos, m)| (pos as u32, m.root, m.version))
    }

    fn bump_tree(&mut self, id: u32, set: Sym) {
        self.completed_phase = 0;
        self.memo.clear();
        let scope = self.items[id as usize].scope;
        self.rel.bump(DepKey::Source(id));
        self.rel.bump(DepKey::Tree(id));
        self.bump_set(set, scope);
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
            self.delete_if_present(KV_TABLE, &kv_phase_item(b'D', phase, owner));
        }
        for phase in 0..self.phase_limit {
            for &id in trees {
                self.delete_if_present(KV_TABLE, &kv_phase_item(b'D', phase, id));
                self.delete_if_present(KV_TABLE, &kv_phase_item(b'O', phase, id));
            }
        }
        for &id in trees {
            self.tags.clear_tree(id);
            self.delete_if_present(KV_TABLE, &kv_u32(b'T', id));
            self.items[id as usize].local_done = false;
            let set = self.items[id as usize].set;
            self.bump_tree(id, set);
        }
    }

    pub fn mark_removed_trees(&mut self, ids: &[u32]) {
        if ids.is_empty() {
            return;
        }
        for &id in ids {
            let m = &mut self.items[id as usize];
            (m.alive, m.version, m.root, m.nodes, m.has_mounts) =
                (false, m.version + 1, 0, 0, false);
            self.tags.clear_tree(id);
            self.trees.remove(id);
            self.cold.remove(id);
            self.delete_if_present(KV_TABLE, &kv_u32(b'T', id));
            self.delete_if_present(TREES_TABLE, &id.to_be_bytes());
            self.delete_if_present(COLD_TABLE, &id.to_be_bytes());
        }
        self.rel.prune_trees(&ids.iter().copied().collect());
    }

    pub fn remove_tree(&mut self, id: u32) {
        self.invalidate_trees(&FxHashSet::from_iter([id]));
        self.mark_removed_trees(&[id]);
    }
}

pub fn for_each_store_output(
    store: &SstStore,
    items: &[TreeMeta],
    mut f: impl FnMut(u16, u32, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let Some(tbl) = store.get_table(KV_TABLE) else {
        return Ok(());
    };
    tbl.for_each_prefix(b"O", |key, val| {
        if key.len() == 7 && !val.is_empty() {
            let phase = u16::from_be_bytes(key[1..3].try_into().expect("phase"));
            let item_id = u32::from_be_bytes(key[3..7].try_into().expect("item"));
            if items.get(item_id as usize).is_some_and(|e| e.alive) {
                f(phase, item_id, val)?;
            }
        }
        Ok(())
    })
}
