pub mod rel;

use std::io;
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::Mutex;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::map_bytes;
use crate::base::symbols::{ROOT, Sym, SymStr};
use crate::base::val::{Loc, TRUE, Val, Vals};
use crate::program::Program;
use crate::session::rel::{EDGES_PREFIX, EDGES_TABLE, KV_TABLE, PreparedEdges, kv_phase_item};
use crate::sink::{CacheSnapshot, Event, MemorySnapshot, Signals};
use crate::sst::{
    LsmTable, MemoryBudget, SstOp, Store, TableProfile, from_bytes, invalid, to_bytes,
};
use crate::tree::{ColdData, TagMap, Tree};

pub use rel::{DepKey, Edge, Rel, kind_tag};

const TREES_TABLE: &str = "trees";
const COLD_TABLE: &str = "cold";
const STRINGS_TABLE: &str = "strings";
const TAGS_TABLE: &str = "tags";
const META_TABLE: &str = "meta";
const META_SESSION_KEY: &[u8] = b"session";
const META_FILES_KEY: &[u8] = b"files";

struct SymEntry(Sym, Arc<str>);

#[inline]
fn sym_hash(sym: Sym) -> u64 {
    sym.0[0] ^ sym.0[1]
}

fn tag_map_bytes(map: &TagMap) -> usize {
    size_of::<TagMap>() + map_bytes(map) + 64
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MemoKey {
    pub func: u32,
    pub scope: u32,
    pub phase: u16,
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

type StoredMeta = (Arc<[Sym]>, Vec<TreeMeta>, u16, Rel, Vec<u32>);

fn load_row<V: for<'de> Deserialize<'de>>(store: &Store, table: &str, key: &[u8]) -> Option<V> {
    store
        .get_table(table)?
        .get_with(key, from_bytes)
        .expect("row get")
        .map(|row| row.expect("decode row"))
}

pub struct Session {
    pub items: Vec<TreeMeta>,
    pub rel: Rel,
    pub memo_stats: Vec<AtomicU64>,
    pub bits: Arc<[Sym]>,
    pub store: Store,
    pub completed_phase: usize,
    pub cfg: Config,
    dirty_strings: Mutex<FxHashMap<Sym, Arc<str>>>,
    pub(crate) name_map: FxHashMap<String, u32>,
    pub(crate) phase_limit: u16,
    pub(crate) scope_groups: Vec<u32>,
}

impl Default for Session {
    fn default() -> Self {
        Self::from_store(Store::in_memory(MemoryBudget::default()), Arc::default())
            .expect("in-memory tables")
    }
}

impl Session {
    fn from_store(mut store: Store, bits: Arc<[Sym]>) -> io::Result<Self> {
        store.table(EDGES_TABLE, TableProfile::prefix(EDGES_PREFIX))?;
        for table in [
            TREES_TABLE,
            COLD_TABLE,
            STRINGS_TABLE,
            TAGS_TABLE,
            META_TABLE,
            KV_TABLE,
        ] {
            store.table(table, TableProfile::default())?;
        }
        Ok(Self {
            items: Vec::new(),
            rel: Rel::default(),
            memo_stats: Vec::new(),
            bits,
            store,
            completed_phase: 0,
            cfg: Config::default(),
            dirty_strings: Mutex::new(FxHashMap::default()),
            name_map: FxHashMap::default(),
            phase_limit: 0,
            scope_groups: Vec::new(),
        })
    }

    pub fn into_store(mut self) -> (Vec<TreeMeta>, Store) {
        self.memo_stats.clear();
        self.dirty_strings.get_mut().clear();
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
        self.store.hot().bump_phase_gen();
        for slot in &mut self.memo_stats {
            *slot.get_mut() = 0;
        }
    }

    #[inline]
    pub fn memo_get(&self, call_hash: u64) -> Option<Arc<MemoEntry>> {
        let hot = self.store.hot();
        hot.get::<MemoEntry>(hot.phase_gen(), call_hash)
    }

    #[inline]
    pub fn memo_put(&self, call_hash: u64, entry: Arc<MemoEntry>) {
        let bytes = entry.approx_bytes();
        let hot = self.store.hot();
        hot.insert(hot.phase_gen(), call_hash, entry, bytes);
    }

    #[inline]
    pub fn subtree_get(&self, cache_key: u64) -> Option<Arc<SubtreeEntry>> {
        let hot = self.store.hot();
        hot.get::<SubtreeEntry>(hot.phase_gen(), cache_key)
    }

    #[inline]
    pub fn subtree_put(&self, cache_key: u64, entry: Arc<SubtreeEntry>) {
        let bytes = entry.approx_bytes();
        let hot = self.store.hot();
        hot.insert(hot.phase_gen(), cache_key, entry, bytes);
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
    pub fn has_tags(&self) -> bool {
        self.store
            .get_table(TAGS_TABLE)
            .is_some_and(|tbl| !tbl.is_empty())
    }

    pub fn tree_tags(&self, tree_id: u32) -> Arc<TagMap> {
        self.load_hot(TAGS_TABLE, tree_id, |map: &mut TagMap| tag_map_bytes(map))
    }

    #[inline]
    pub fn tag(&self, loc: Loc, key: Sym) -> Option<Val> {
        if !self.has_tags() {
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
        let mut map = (*self.tree_tags(tree_id)).clone();
        let mut changed = false;
        for (node, key, val) in iter {
            if map.insert((node, key), val) != Some(val) {
                changed = true;
            }
        }
        if changed {
            let encoded = to_bytes(&map);
            let bytes = tag_map_bytes(&map);
            self.table(TAGS_TABLE)
                .put(tree_id.to_be_bytes().to_vec(), encoded);
            self.store
                .hot()
                .insert(0, u64::from(tree_id), Arc::new(map), bytes);
        }
        changed
    }

    pub fn clear_tree_tags(&mut self, tree_id: u32) {
        self.store.hot().remove::<TagMap>(0, u64::from(tree_id));
        self.delete_if_present(TAGS_TABLE, &tree_id.to_be_bytes());
    }

    pub fn set_scope_groups(&mut self, program: &Program) {
        self.scope_groups = (0..program.scope_sees.len() as u32)
            .map(|scope| program.scope_group(scope))
            .collect();
    }

    #[inline]
    pub fn scope_group(&self, scope: u32) -> u32 {
        self.scope_groups.get(scope as usize).copied().unwrap_or(0)
    }

    pub(crate) fn bump_set(&mut self, set: Sym, scope: u32) {
        let group = self.scope_group(scope);
        self.rel.bump(DepKey::Set(set, group));
        if group != 0 {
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

    pub fn set_profiling(&mut self, on: bool) {
        self.store.set_profiling(on);
    }

    pub fn cache_snapshots(&self) -> Vec<CacheSnapshot> {
        vec![
            self.store.hot().snapshot(),
            self.store.block_cache().snapshot("blocks"),
        ]
    }

    pub fn memory_snapshot(&self) -> MemorySnapshot {
        MemorySnapshot {
            caches: self
                .cache_snapshots()
                .into_iter()
                .map(|snap| (snap.name, snap.live_bytes))
                .collect(),
            memtable_bytes: self.store.memtable_bytes(),
            sst_levels: self.store.sst_levels(),
            tables: self.store.table_stats(),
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
        if dir.join("MANIFEST").exists() {
            let mut store = Store::open_or_create(dir, budget)?;
            if store.manifest().program_hash == program_hash
                && let Some(loaded) = store
                    .table(META_TABLE, TableProfile::default())?
                    .get_with(META_SESSION_KEY, from_bytes::<StoredMeta>)?
            {
                let (loaded_bits, mut items, phase_limit, rel, scope_groups) = loaded?;
                let completed_phase = store.manifest().completed_phase as usize;
                let mut session = Self::from_store(store, loaded_bits)?;
                for (pos, item) in items.iter_mut().enumerate() {
                    if !item.name.is_empty() {
                        item.name_sym = Sym::from_str(&item.name);
                        session.name_map.insert(item.name.clone(), pos as u32);
                    }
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
        let mut store = Store::create_fresh(dir, budget)?;
        store.manifest_mut().program_hash = program_hash;
        let session = Self::from_store(store, bits)?;
        session.register_long_strings(long_strings);
        Ok(session)
    }

    fn cache_sym(&self, sym: Sym, arc: Arc<str>) -> Arc<str> {
        let bytes = arc.len() + 64;
        self.store.hot().insert(
            0,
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
                .get::<SymEntry>(0, sym_hash(sym))
                .is_some_and(|entry| entry.0 == sym)
        {
            return;
        }
        let arc: Arc<str> = Arc::from(text);
        self.dirty_strings
            .lock()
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
            .get::<SymEntry>(0, sym_hash(sym))
            .filter(|entry| entry.0 == sym)
        {
            return SymStr::Shared(Arc::clone(&entry.1));
        }
        if let Some(arc) = self.dirty_strings.lock().get(&sym).cloned() {
            return SymStr::Shared(self.cache_sym(sym, arc));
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
        SymStr::Shared(self.cache_sym(sym, arc))
    }

    fn flush_dirty_strings(&mut self) -> io::Result<()> {
        let dirty = std::mem::take(self.dirty_strings.get_mut());
        if dirty.is_empty() {
            return Ok(());
        }
        let tbl = self.store.table(STRINGS_TABLE, TableProfile::default())?;
        for (sym, text) in dirty {
            tbl.put(sym.to_be_bytes().to_vec(), text.as_bytes().to_vec());
        }
        Ok(())
    }

    pub fn flush_if_over_budget(&mut self) -> io::Result<Vec<SstOp>> {
        self.flush_dirty_strings()?;
        self.store.flush_if_over_budget()
    }

    pub fn save(&mut self, program_hash: u64, signals: &Signals) -> io::Result<()> {
        self.clear_memo();
        self.flush_dirty_strings()?;
        self.store.hot().clear();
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
            .filter(|item| item.alive && !item.name.is_empty())
            .map(|item| (item.name.clone(), item.fingerprint))
            .collect();
        let files_bytes = to_bytes(&file_list);
        let meta_tbl = self.store.table(META_TABLE, TableProfile::default())?;
        meta_tbl.put(META_SESSION_KEY.to_vec(), meta_bytes);
        meta_tbl.put(META_FILES_KEY.to_vec(), files_bytes);
        let manifest = self.store.manifest_mut();
        manifest.program_hash = program_hash;
        manifest.completed_phase = self.completed_phase as u32;
        for op in self.store.flush_all()? {
            signals.send(Event::SstOp(op));
        }
        Ok(())
    }

    pub fn read_file_list(dir: &Path, program_hash: u64) -> io::Result<Vec<(String, Fingerprint)>> {
        let manifest = Store::read_manifest(dir)?;
        if manifest.program_hash != program_hash {
            return Err(invalid("snapshot program hash mismatch"));
        }
        let bytes = Store::read_persisted(dir, &manifest, META_TABLE, META_FILES_KEY)?
            .ok_or_else(|| invalid("missing snapshot file list"))?;
        from_bytes(&bytes)
    }

    fn load_hot<V: Default + for<'de> Deserialize<'de> + Send + Sync + 'static>(
        &self,
        table: &str,
        id: u32,
        prep: impl FnOnce(&mut V) -> usize,
    ) -> Arc<V> {
        let key = u64::from(id);
        if let Some(cached) = self.store.hot().get::<V>(0, key) {
            return cached;
        }
        let mut val: V = load_row(&self.store, table, &id.to_be_bytes()).unwrap_or_default();
        let bytes = prep(&mut val);
        let arc = Arc::new(val);
        self.store.hot().insert(0, key, Arc::clone(&arc), bytes);
        arc
    }

    pub fn tree(&self, id: u32) -> Arc<Tree> {
        self.load_hot(TREES_TABLE, id, |tree: &mut Tree| {
            tree.bits = self.bits.clone();
            tree.rebuild_cache();
            size_of::<Tree>() + tree.hot_bytes()
        })
    }

    pub fn cold(&self, tree_id: u32) -> Arc<ColdData> {
        self.load_hot(COLD_TABLE, tree_id, |cold: &mut ColdData| {
            cold.approx_bytes()
        })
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
        let (prev_set, prev_scope, prev_alive) = (
            self.items[id as usize].set,
            self.items[id as usize].scope,
            self.items[id as usize].alive,
        );
        if prev_set != set || prev_scope != scope {
            if prev_alive {
                self.bump_set(prev_set, prev_scope);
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
        let (prev_set, prev_scope) = (self.items[id as usize].set, self.items[id as usize].scope);
        if prev_set == set && prev_scope == scope {
            return;
        }
        if invalidate {
            self.invalidate_trees(&FxHashSet::from_iter([id]));
        } else {
            self.bump_set(prev_set, prev_scope);
        }
        (self.items[id as usize].set, self.items[id as usize].scope) = (set, scope);
        self.bump_set(set, scope);
    }

    pub fn store_encoded_tree(
        &mut self,
        id: u32,
        mut tree: Tree,
        tree_encoded: Vec<u8>,
        cold: Option<(ColdData, Vec<u8>)>,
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
        let key_bytes = id.to_be_bytes().to_vec();
        let tree_bytes = size_of::<Tree>() + tree.hot_bytes();
        self.table(TREES_TABLE).put(key_bytes.clone(), tree_encoded);
        self.store
            .hot()
            .insert(0, u64::from(id), Arc::new(tree), tree_bytes);
        if let Some((cold, cold_encoded)) = cold {
            let cold_bytes = cold.approx_bytes();
            self.table(COLD_TABLE).put(key_bytes, cold_encoded);
            self.store
                .hot()
                .insert(0, u64::from(id), Arc::new(cold), cold_bytes);
        }
        if let Some(d_bytes) = local_deps {
            self.table(KV_TABLE)
                .put(kv_phase_item(b'D', 0, id).to_vec(), d_bytes);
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
        let cold_encoded = cold.map(|data| {
            let encoded = to_bytes(&data);
            (data, encoded)
        });
        self.store_encoded_tree(id, tree, tree_encoded, cold_encoded, local_deps);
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

    fn bump_tree(&mut self, id: u32, set: Sym) {
        self.completed_phase = 0;
        self.clear_memo();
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
            self.clear_tree_tags(id);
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
            let meta = &mut self.items[id as usize];
            (
                meta.alive,
                meta.version,
                meta.root,
                meta.nodes,
                meta.has_mounts,
            ) = (false, meta.version + 1, 0, 0, false);
            self.clear_tree_tags(id);
            self.store.hot().remove::<Tree>(0, u64::from(id));
            self.store.hot().remove::<ColdData>(0, u64::from(id));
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
    store: &Store,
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
            if items.get(item_id as usize).is_some_and(|entry| entry.alive) {
                f(phase, item_id, val)?;
            }
        }
        Ok(())
    })
}
