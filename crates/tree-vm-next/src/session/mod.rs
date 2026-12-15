pub mod memo;
pub mod rel;

use std::fs;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};

use crate::base::symbols::{ROOT, Sym, SymStr};
use crate::base::val::TRUE;
use crate::base::{cap_bytes, map_spill_bytes};
use crate::session::memo::{from_bytes, invalid, to_bytes};
use crate::session::rel::{EDGE_OWNERS_PREFIX, EDGE_OWNERS_TABLE, EDGES_PREFIX, EDGES_TABLE};
use crate::sst::store::write_atomic_file;
use crate::sst::{LsmTable, MemoryBudget, SstStore, TableProfile};
use crate::tree::{ColdData, Tree};

pub use memo::{DepKey, Edge, MemoEntry, MemoKey, PhaseMemo};
pub use rel::{
    EdgeSlotKey, LookupSlice, LookupTable, OwnedEdge, PhaseVersion, Rel, SubtreeCache,
    SubtreeSlice, SyncBatch, SyncRow,
};

const DEPS_TABLE: &str = "deps";
const OUTPUT_TABLE: &str = "output";
const TREES_TABLE: &str = "trees";
const COLD_TABLE: &str = "cold";
const STRINGS_TABLE: &str = "strings";
const META_TABLE: &str = "meta";
const META_SESSION_KEY: &[u8] = b"session";
const FILES_FILE: &str = "FILES";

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
    pub set: Sym,
    pub scope: u32,
    pub base_scope: u32,
    pub version: u32,
    pub root: u32,
    pub alive: bool,
    pub frozen: bool,
    pub fingerprint: Fingerprint,
}

#[derive(Clone)]
pub struct Config {
    pub observe: bool,
    pub max_memos: usize,
    pub budget_ms: u64,
    pub max_edges: usize,
    pub abort: Option<Arc<AtomicBool>>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            observe: false,
            max_memos: 1_500_000,
            budget_ms: 0,
            max_edges: 0,
            abort: None,
        }
    }
}

const CACHE_SHARDS: usize = 16;

struct CacheEntry<V> {
    val: Arc<V>,
    bytes: usize,
    visited: AtomicBool,
    dirty: bool,
}

struct CacheShard<V> {
    entries: FxHashMap<u32, CacheEntry<V>>,
    bytes: usize,
    dirty_bytes: usize,
}

impl<V> CacheShard<V> {
    fn insert(&mut self, key: u32, val: Arc<V>, bytes: usize, dirty: bool) {
        let entry = CacheEntry {
            val,
            bytes,
            visited: AtomicBool::new(true),
            dirty,
        };
        if let Some(old) = self.entries.insert(key, entry) {
            self.bytes -= old.bytes;
            if old.dirty {
                self.dirty_bytes -= old.bytes;
            }
        }
        self.bytes += bytes;
        if dirty {
            self.dirty_bytes += bytes;
        }
    }

    fn evict_to(&mut self, limit: usize, allow_dirty: bool, spilled: &mut Vec<(u32, Arc<V>)>) {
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

struct Cache<V> {
    shards: [RwLock<CacheShard<V>>; CACHE_SHARDS],
    shard_budget: usize,
}

impl<V> Cache<V> {
    fn new(max_bytes: usize) -> Self {
        Self {
            shards: std::array::from_fn(|_| {
                RwLock::new(CacheShard {
                    entries: FxHashMap::default(),
                    bytes: 0,
                    dirty_bytes: 0,
                })
            }),
            shard_budget: max_bytes / CACHE_SHARDS,
        }
    }

    fn shard(&self, key: u32) -> &RwLock<CacheShard<V>> {
        &self.shards[(key as usize) & (CACHE_SHARDS - 1)]
    }

    fn shard_mut(&mut self, key: u32) -> &mut CacheShard<V> {
        self.shards[(key as usize) & (CACHE_SHARDS - 1)]
            .get_mut()
            .expect("cache")
    }

    fn get(&self, key: u32) -> Option<Arc<V>> {
        let guard = self.shard(key).read().expect("cache");
        let entry = guard.entries.get(&key)?;
        if !entry.visited.load(Ordering::Relaxed) {
            entry.visited.store(true, Ordering::Relaxed);
        }
        Some(Arc::clone(&entry.val))
    }

    fn insert_clean(&self, key: u32, val: V, bytes: usize) -> Arc<V> {
        let arc = Arc::new(val);
        if self.shard_budget == 0 || bytes > self.shard_budget {
            return arc;
        }
        let mut guard = self.shard(key).write().expect("cache");
        if guard.entries.contains_key(&key) {
            return arc;
        }
        if guard.bytes + bytes > self.shard_budget {
            if guard.dirty_bytes + bytes > self.shard_budget {
                return arc;
            }
            let target = (self.shard_budget * 3 / 4).min(self.shard_budget - bytes);
            guard.evict_to(target, false, &mut Vec::new());
        }
        guard.insert(key, Arc::clone(&arc), bytes, false);
        arc
    }

    fn insert_dirty(&mut self, key: u32, val: V, bytes: usize) {
        self.shard_mut(key).insert(key, Arc::new(val), bytes, true);
    }

    fn remove(&mut self, key: u32) {
        let shard = self.shard_mut(key);
        if let Some(old) = shard.entries.remove(&key) {
            shard.bytes -= old.bytes;
            if old.dirty {
                shard.dirty_bytes -= old.bytes;
            }
        }
    }

    fn spill(&mut self, store: &mut SstStore, table: &str, all_dirty: bool)
    where
        V: Serialize + Send + Sync,
    {
        let mut entries = Vec::new();
        for shard in &mut self.shards {
            let shard = shard.get_mut().expect("cache");
            let overflow = !all_dirty && shard.bytes > self.shard_budget;
            if overflow {
                shard.evict_to(self.shard_budget * 3 / 4, true, &mut entries);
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
        if entries.is_empty() {
            return;
        }
        let encoded: Vec<_> = entries
            .par_iter()
            .map(|(id, val)| (id.to_be_bytes().to_vec(), to_bytes(&**val)))
            .collect();
        let tbl = store.table(table, TableProfile::default()).expect("table");
        for (key, val) in encoded {
            tbl.put(key, val);
        }
    }

    fn sum(&self, f: impl Fn(&CacheShard<V>) -> usize) -> usize {
        self.shards
            .iter()
            .map(|s| f(&s.read().expect("cache")))
            .sum()
    }
}

#[derive(Default)]
struct StringCache {
    entries: FxHashMap<Sym, Arc<str>>,
    pending: Vec<(Sym, Arc<str>)>,
    bytes: usize,
}

type StoredMeta = (Arc<[Sym]>, Vec<TreeMeta>, u16, bool, Rel);

static NEXT_SESSION_ID: AtomicU64 = AtomicU64::new(1);

fn preopen_tables(store: &mut SstStore) -> io::Result<()> {
    store.table(EDGES_TABLE, TableProfile::prefix(EDGES_PREFIX))?;
    store.table(EDGE_OWNERS_TABLE, TableProfile::prefix(EDGE_OWNERS_PREFIX))?;
    for name in [
        DEPS_TABLE,
        OUTPUT_TABLE,
        TREES_TABLE,
        COLD_TABLE,
        STRINGS_TABLE,
    ] {
        store.table(name, TableProfile::default())?;
    }
    Ok(())
}

pub(crate) fn phase_item_key(phase: u16, item_id: u32) -> [u8; 6] {
    let mut key = [0u8; 6];
    key[0..2].copy_from_slice(&phase.to_be_bytes());
    key[2..6].copy_from_slice(&item_id.to_be_bytes());
    key
}

fn load_row<V: for<'de> Deserialize<'de>>(store: &SstStore, table: &str, id: u32) -> Option<V> {
    store
        .get_table(table)?
        .get_with(&id.to_be_bytes(), from_bytes)
        .expect("row get")
        .map(|res| res.expect("decode row"))
}

fn cold_bytes(cold: &ColdData) -> usize {
    cold.source.len()
        + cap_bytes(&cold.lines)
        + cap_bytes(&cold.spans)
        + map_spill_bytes(&cold.tags)
        + 128
}

pub struct Session {
    pub id: u64,
    pub items: Vec<TreeMeta>,
    pub rel: Rel,
    pub memo: PhaseMemo,
    pub bits: Arc<[Sym]>,
    pub store: SstStore,
    pub completed_phase: usize,
    pub cfg: Config,
    pub scope_kinds: Vec<Sym>,
    strings: RwLock<StringCache>,
    trees: Cache<Tree>,
    cold: Cache<ColdData>,
    pub(crate) name_map: FxHashMap<String, u32>,
    pub(crate) phase_limit: u16,
    pub(crate) has_lookup_deps: bool,
}

impl Default for Session {
    fn default() -> Self {
        Self::from_store(
            SstStore::in_memory(MemoryBudget::default()),
            Arc::default(),
            Vec::new(),
        )
        .expect("in-memory tables")
    }
}

impl Session {
    fn from_store(
        mut store: SstStore,
        bits: Arc<[Sym]>,
        scope_kinds: Vec<Sym>,
    ) -> io::Result<Self> {
        preopen_tables(&mut store)?;
        let budget = *store.budget();
        Ok(Self {
            id: NEXT_SESSION_ID.fetch_add(1, Ordering::Relaxed),
            items: Vec::new(),
            rel: Rel::default(),
            memo: PhaseMemo::new(budget.memo_bytes(), Config::default().max_memos),
            bits,
            store,
            completed_phase: 0,
            cfg: Config::default(),
            scope_kinds,
            strings: RwLock::default(),
            trees: Cache::new(budget.tree_cache_bytes()),
            cold: Cache::new(budget.total_bytes * 15 / 100),
            name_map: FxHashMap::default(),
            phase_limit: 0,
            has_lookup_deps: false,
        })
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
        scope_kinds: &[Sym],
        budget: MemoryBudget,
    ) -> io::Result<Self> {
        if dir.join("MANIFEST").exists() && dir.join(FILES_FILE).exists() {
            let manifest = SstStore::read_manifest(dir)?;
            if manifest.program_hash == program_hash {
                let mut store = SstStore::open_or_create(dir, budget)?;
                let meta_bytes = store
                    .table(META_TABLE, TableProfile::default())?
                    .get(META_SESSION_KEY)?
                    .ok_or_else(|| invalid("missing session meta"))?;
                let (loaded_bits, items, phase_limit, has_lookup_deps, mut rel): StoredMeta =
                    from_bytes(&meta_bytes)?;
                rel.has_unbacked_lookups = has_lookup_deps
                    || rel
                        .versions
                        .keys()
                        .any(|key| matches!(key, DepKey::LookupKey(..)));
                let completed_phase = store.manifest().completed_phase as usize;
                let mut session = Self::from_store(store, loaded_bits, scope_kinds.to_vec())?;
                session.name_map = items
                    .iter()
                    .enumerate()
                    .filter(|(_, item)| !item.name.is_empty())
                    .map(|(pos, item)| (item.name.clone(), pos as u32))
                    .collect();
                session.items = items;
                session.rel = rel;
                session.completed_phase = completed_phase;
                session.phase_limit = phase_limit;
                session.has_lookup_deps = has_lookup_deps;
                return Ok(session);
            }
        }
        let mut store = SstStore::create_fresh(dir, budget)?;
        let _ = fs::remove_file(dir.join(FILES_FILE));
        store.manifest_mut().program_hash = program_hash;
        let session = Self::from_store(store, bits, scope_kinds.to_vec())?;
        session.register_long_strings(long_strings);
        Ok(session)
    }

    fn record_long(&self, sym: Sym, text: &str) {
        if sym.is_inline()
            || self
                .strings
                .read()
                .expect("strings")
                .entries
                .contains_key(&sym)
        {
            return;
        }
        let mut guard = self.strings.write().expect("strings");
        if !guard.entries.contains_key(&sym) {
            let arc: Arc<str> = Arc::from(text);
            guard.bytes += text.len();
            guard.entries.insert(sym, Arc::clone(&arc));
            guard.pending.push((sym, arc));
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
        if let Some(found) = self.strings.read().expect("strings").entries.get(&sym) {
            return SymStr::Shared(Arc::clone(found));
        }
        let key = sym.to_be_bytes();
        let Some(arc) = self.store.get_table(STRINGS_TABLE).and_then(|tbl| {
            tbl.get_with(&key, |raw| {
                Arc::<str>::from(std::str::from_utf8(raw).unwrap_or(""))
            })
            .expect("strings get")
        }) else {
            return SymStr::EMPTY;
        };
        let mut guard = self.strings.write().expect("strings");
        if guard.entries.insert(sym, Arc::clone(&arc)).is_none() {
            guard.bytes += arc.len();
        }
        SymStr::Shared(arc)
    }

    pub fn cached_string_count(&self) -> usize {
        self.strings.read().expect("strings").entries.len()
    }

    pub fn flush_strings(&mut self) -> io::Result<()> {
        let cache_limit = self.store.budget().total_bytes * 5 / 100;
        let guard = self.strings.get_mut().expect("strings");
        if self.store.dir().is_none() && guard.bytes <= cache_limit {
            return Ok(());
        }
        if !guard.pending.is_empty() {
            let tbl = self.store.table(STRINGS_TABLE, TableProfile::default())?;
            for (sym, text) in guard.pending.drain(..) {
                tbl.put(sym.to_be_bytes().to_vec(), text.as_bytes().to_vec());
            }
        }
        if guard.bytes > cache_limit {
            guard.entries.clear();
            guard.bytes = 0;
        }
        Ok(())
    }

    pub fn flush_if_over_budget(&mut self) -> io::Result<Vec<String>> {
        self.flush_strings()?;
        self.trees.spill(&mut self.store, TREES_TABLE, false);
        self.cold.spill(&mut self.store, COLD_TABLE, false);
        self.store.flush_if_over_budget()
    }

    pub fn save(&mut self, program_hash: u64) -> io::Result<()> {
        self.has_lookup_deps |= !self
            .rel
            .lookup_tables
            .read()
            .expect("lookup_tables")
            .is_empty();
        self.flush_strings()?;
        self.trees.spill(&mut self.store, TREES_TABLE, true);
        self.cold.spill(&mut self.store, COLD_TABLE, true);
        let meta_bytes = to_bytes(&(
            &*self.bits,
            &self.items,
            self.phase_limit,
            self.has_lookup_deps,
            &self.rel,
        ));
        self.table(META_TABLE)
            .put(META_SESSION_KEY.to_vec(), meta_bytes);
        if let Some(dir) = self.store.dir().map(Path::to_path_buf) {
            let file_list: Vec<(String, Fingerprint)> = self
                .items
                .iter()
                .filter(|meta| meta.alive && !meta.name.is_empty())
                .map(|meta| (meta.name.clone(), meta.fingerprint))
                .collect();
            write_atomic_file(&dir, FILES_FILE, &to_bytes(&file_list))?;
        }
        let manifest = self.store.manifest_mut();
        manifest.program_hash = program_hash;
        manifest.completed_phase = self.completed_phase as u32;
        self.store.flush_all()
    }

    pub fn read_file_list(dir: &Path, program_hash: u64) -> io::Result<Vec<(String, Fingerprint)>> {
        if SstStore::read_manifest(dir)?.program_hash != program_hash {
            return Err(invalid("snapshot program hash mismatch"));
        }
        from_bytes(&fs::read(dir.join(FILES_FILE))?)
    }

    pub fn tree(&self, id: u32) -> Arc<Tree> {
        if let Some(cached) = self.trees.get(id) {
            return cached;
        }
        let mut tree: Tree = load_row(&self.store, TREES_TABLE, id).unwrap_or_else(|| {
            let mut empty = Tree::default();
            if let Some(meta) = self.items.get(id as usize) {
                empty.name = meta.name.clone();
            }
            empty
        });
        tree.bits = self.bits.clone();
        tree.rebuild_cache(&self.scope_kinds);
        let bytes = std::mem::size_of::<Tree>() + tree.hot_bytes();
        self.trees.insert_clean(id, tree, bytes)
    }

    pub fn cached_tree_count(&self) -> usize {
        self.trees.sum(|s| s.entries.len())
    }

    pub fn cached_tree_bytes(&self) -> usize {
        self.trees.sum(|s| s.bytes)
    }

    pub fn cold(&self, tree_id: u32) -> Arc<ColdData> {
        if let Some(cached) = self.cold.get(tree_id) {
            return cached;
        }
        let data: ColdData = load_row(&self.store, COLD_TABLE, tree_id).unwrap_or_default();
        let bytes = cold_bytes(&data);
        self.cold.insert_clean(tree_id, data, bytes)
    }

    pub fn store_frozen_tree(&mut self, id: u32, mut tree: Tree, cold: ColdData) {
        if !tree.long_strings.is_empty() {
            let drained = std::mem::take(&mut tree.long_strings);
            self.register_long_strings(&drained);
        }
        if let Some(meta) = self.items.get_mut(id as usize) {
            meta.root = tree.root;
            meta.frozen = tree.is_frozen();
        }
        let tree_bytes = std::mem::size_of::<Tree>() + tree.hot_bytes();
        let c_bytes = cold_bytes(&cold);
        self.trees.insert_dirty(id, tree, tree_bytes);
        self.cold.insert_dirty(id, cold, c_bytes);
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

    pub fn set_item_deps(&mut self, phase: u16, item_id: u32, deps: &[(DepKey, u32)]) {
        self.phase_limit = self.phase_limit.max(phase.saturating_add(1));
        self.has_lookup_deps |= deps
            .iter()
            .any(|&(key, _)| matches!(key, DepKey::LookupKey(..)));
        self.table(DEPS_TABLE)
            .put(phase_item_key(phase, item_id).to_vec(), to_bytes(deps));
    }

    pub fn item_is_stale(&self, phase: u16, item_id: u32) -> bool {
        let Some(tbl) = self.store.get_table(DEPS_TABLE) else {
            return true;
        };
        tbl.get_with(&phase_item_key(phase, item_id), |bytes| {
            from_bytes::<Vec<(DepKey, u32)>>(bytes).map_or(true, |deps| {
                deps.into_iter().any(|(k, v)| self.rel.version(k) != v)
            })
        })
        .expect("deps get")
        .unwrap_or(true)
    }

    pub fn set_item_out(&mut self, phase: u16, item_id: u32, bytes: &[u8]) {
        self.phase_limit = self.phase_limit.max(phase.saturating_add(1));
        let key = phase_item_key(phase, item_id);
        if !bytes.is_empty() {
            self.table(OUTPUT_TABLE).put(key.to_vec(), bytes.to_vec());
        } else {
            self.delete_if_present(OUTPUT_TABLE, &key);
        }
    }

    pub fn for_each_output(
        &self,
        mut f: impl FnMut(u16, u32, &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        let Some(tbl) = self.store.get_table(OUTPUT_TABLE) else {
            return Ok(());
        };
        tbl.for_each_range(&[], None, |key, val| {
            if key.len() != 6 || val.is_empty() {
                return Ok(());
            }
            let phase = u16::from_be_bytes(key[0..2].try_into().expect("phase"));
            let item_id = u32::from_be_bytes(key[2..6].try_into().expect("item"));
            if self.items.get(item_id as usize).is_some_and(|e| e.alive) {
                f(phase, item_id, val)?;
            }
            Ok(())
        })
    }

    pub fn scan_output(&self) -> io::Result<Vec<(u16, u32, Vec<u8>)>> {
        let mut out = Vec::new();
        self.for_each_output(|phase, item_id, bytes| {
            out.push((phase, item_id, bytes.to_vec()));
            Ok(())
        })?;
        Ok(out)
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
            let meta = &self.items[id as usize];
            !meta.alive || meta.fingerprint != print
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

    fn bump_tree(&mut self, id: u32, set: Sym) {
        self.completed_phase = 0;
        self.memo.clear();
        for key in [DepKey::Source(id), DepKey::Tree(id), DepKey::Set(set)] {
            self.rel.bump(key);
        }
        if !self.rel.has_unbacked_lookups {
            return;
        }
        self.rel.has_unbacked_lookups = false;
        let mut unbacked: FxHashSet<DepKey> = self
            .rel
            .versions
            .keys()
            .copied()
            .filter(|key| matches!(key, DepKey::LookupKey(..)))
            .collect();
        if let Some(tbl) = self.store.get_table(DEPS_TABLE) {
            tbl.for_each_range(&[], None, |_, bytes| {
                if let Ok(deps) = from_bytes::<Vec<(DepKey, u32)>>(bytes) {
                    unbacked.extend(
                        deps.into_iter()
                            .map(|(key, _)| key)
                            .filter(|key| matches!(key, DepKey::LookupKey(..))),
                    );
                }
                Ok(())
            })
            .expect("deps scan");
        }
        for key in unbacked {
            self.rel.bump(key);
        }
    }

    pub fn add_tree_with_print(
        &mut self,
        tree: Tree,
        set: Sym,
        scope: u32,
        fingerprint: Fingerprint,
    ) -> u32 {
        let id = self.items.len() as u32;
        self.items.push(TreeMeta {
            set,
            ..Default::default()
        });
        self.set_tree_entry(id, tree, set, scope, fingerprint);
        self.bump_tree(id, set);
        id
    }

    pub fn invalidate(&mut self, id: u32) {
        self.invalidate_trees(&FxHashSet::from_iter([id]));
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
            self.delete_if_present(DEPS_TABLE, &phase_item_key(phase, owner));
        }
        for phase in 0..self.phase_limit {
            for &id in trees {
                let key = phase_item_key(phase, id);
                self.delete_if_present(DEPS_TABLE, &key);
                self.delete_if_present(OUTPUT_TABLE, &key);
            }
        }
        for &id in trees {
            let set = self.items[id as usize].set;
            self.bump_tree(id, set);
        }
    }

    pub fn set_tree_entry(
        &mut self,
        id: u32,
        mut tree: Tree,
        set: Sym,
        scope: u32,
        fingerprint: Fingerprint,
    ) {
        if self.items[id as usize].set != set {
            self.rel.bump(DepKey::Set(set));
        }
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, ROOT, TRUE);
        let name = tree.name.clone();
        if !name.is_empty() {
            self.name_map.insert(name.clone(), id);
        }
        let item = &mut self.items[id as usize];
        *item = TreeMeta {
            name,
            set,
            scope,
            base_scope: scope,
            version: item.version + 1,
            root: tree.root,
            alive: true,
            frozen: false,
            fingerprint,
        };
        let cold = tree.freeze(id, &self.scope_kinds, true);
        self.store_frozen_tree(id, tree, cold);
    }

    pub fn replace_tree_full(
        &mut self,
        id: u32,
        tree: Tree,
        set: Sym,
        scope: u32,
        fingerprint: Fingerprint,
    ) {
        self.invalidate(id);
        self.set_tree_entry(id, tree, set, scope, fingerprint);
    }

    pub fn mark_removed(&mut self, id: u32) {
        let meta = &mut self.items[id as usize];
        meta.alive = false;
        meta.version += 1;
        meta.root = 0;
        meta.frozen = false;
        self.trees.remove(id);
        self.cold.remove(id);
        let key = id.to_be_bytes();
        self.delete_if_present(TREES_TABLE, &key);
        self.delete_if_present(COLD_TABLE, &key);
    }

    pub fn remove_tree(&mut self, id: u32) {
        self.invalidate(id);
        self.mark_removed(id);
    }
}
