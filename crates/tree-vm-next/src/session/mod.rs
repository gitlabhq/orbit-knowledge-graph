pub mod crag;
pub mod persist;
pub mod rel;

use std::mem::size_of_val;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::arena::{cap_bytes, map_bytes};
use crate::base::symbols::{ROOT, SymbolTable};
use crate::base::val::TRUE;
use crate::tree::Tree;

pub use crag::{BATCH_FUNC_BIT, Crag, CragBytes, DepKey, Edge, Memo, PRIO_MASK, PRIO_TOUCHED_BIT};
pub use rel::{
    EdgeSlotKey, GenerationalCache, LookupSlice, LookupTable, PhaseVersion, Rel, RelBytes,
    SubtreeCache, SubtreeSlice, SyncBatch, SyncRow,
};

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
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

#[derive(Clone, Default)]
pub struct Entry {
    pub tree: Tree,
    pub set: u32,
    pub scope: u32,
    pub base_scope: u32,
    pub version: u32,
    pub alive: bool,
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

pub type ItemDeps = FxHashMap<(usize, u32), Box<[(DepKey, u32)]>>;

static NEXT_SESSION_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_session_id() -> u64 {
    NEXT_SESSION_ID.fetch_add(1, Ordering::Relaxed)
}

pub struct Session {
    pub id: u64,
    pub symbols: SymbolTable,
    pub items: Vec<Entry>,
    pub rel: Rel,
    pub crag: Crag,
    pub bits: Arc<[u32]>,
    pub item_deps: ItemDeps,
    pub item_out: FxHashMap<(usize, u32), Box<[u8]>>,
    pub completed_phase: usize,
    pub cfg: Config,
    pub(crate) name_map: FxHashMap<String, u32>,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            id: next_session_id(),
            symbols: SymbolTable::default(),
            items: Vec::new(),
            rel: Rel::default(),
            crag: Crag::default(),
            bits: Arc::default(),
            item_deps: ItemDeps::default(),
            item_out: FxHashMap::default(),
            completed_phase: 0,
            cfg: Config::default(),
            name_map: FxHashMap::default(),
        }
    }
}

impl Session {
    pub fn new(symbols: &SymbolTable, bits: Arc<[u32]>) -> Self {
        Self {
            symbols: symbols.clone(),
            bits,
            ..Default::default()
        }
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
        match self.name_map.get(name) {
            Some(&id) => {
                let entry = &self.items[id as usize];
                !entry.alive || entry.fingerprint != print
            }
            None => true,
        }
    }

    pub fn alive_names(&self) -> impl Iterator<Item = &str> {
        self.items
            .iter()
            .filter(|item| item.alive && !item.tree.name.is_empty())
            .map(|item| item.tree.name.as_str())
    }

    pub fn set_members<'a>(
        &'a self,
        set: u32,
        sees: &'a [u32],
    ) -> impl Iterator<Item = (u32, u32, u32)> + 'a {
        self.items
            .iter()
            .enumerate()
            .filter(move |(_, entry)| {
                entry.alive && entry.set == set && sees.contains(&entry.scope)
            })
            .map(|(idx, entry)| (idx as u32, entry.tree.root, entry.version))
    }

    fn bump_tree(&mut self, id: u32, set: u32) {
        self.completed_phase = 0;
        self.rel.bump(DepKey::Source(id));
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
        if self.rel.has_unbacked_lookups {
            self.rel.has_unbacked_lookups = false;
            let unbacked: FxHashSet<DepKey> = self
                .rel
                .versions
                .keys()
                .copied()
                .chain(
                    self.item_deps
                        .values()
                        .flat_map(|deps| deps.iter().map(|&(key, _)| key)),
                )
                .filter(|key| matches!(key, DepKey::LookupKey(..)))
                .collect();
            for key in unbacked {
                self.rel.bump(key);
            }
        }
    }

    fn prep_tree(&self, mut tree: Tree) -> Tree {
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, ROOT, TRUE);
        tree
    }

    pub fn add_tree_with_print(
        &mut self,
        tree: Tree,
        set: u32,
        scope: u32,
        fingerprint: Fingerprint,
    ) -> u32 {
        let id = self.items.len() as u32;
        let tree = self.prep_tree(tree);
        if !tree.name.is_empty() {
            self.name_map.insert(tree.name.clone(), id);
        }
        self.items.push(Entry {
            tree,
            set,
            scope,
            base_scope: scope,
            version: 1,
            alive: true,
            fingerprint,
        });
        self.bump_tree(id, set);
        id
    }

    fn clear_dead_entry(entry: &mut Entry) {
        entry.alive = false;
        entry.version += 1;
        entry.tree.source = Arc::default();
        entry.tree.lines = Vec::new();
        entry.tree.nodes = Vec::new();
        entry.tree.tags.clear();
        entry.tree.tags.shrink_to_fit();
        entry.tree.mounts = Vec::new();
        entry.tree.free = Vec::new();
        entry.tree.born = Vec::new();
        entry.tree.subtree_mask = Vec::new();
        entry.tree.owner = Vec::new();
        entry.tree.kind_mask = 0;
        entry.tree.root = 0;
    }

    pub fn invalidate(&mut self, id: u32, set: u32) {
        for (phase, owner) in self.rel.retract_tree(id) {
            self.item_deps.remove(&(phase as usize, owner));
        }
        self.item_deps.retain(|&(_, item_id), _| item_id != id);
        self.item_out.retain(|&(_, item_id), _| item_id != id);
        self.bump_tree(id, set);
    }

    pub fn invalidate_trees(&mut self, trees: &FxHashSet<u32>) {
        if trees.is_empty() {
            return;
        }
        for (phase, owner) in self.rel.retract_trees(trees) {
            self.item_deps.remove(&(phase as usize, owner));
        }
        self.item_deps
            .retain(|&(_, item_id), _| !trees.contains(&item_id));
        self.item_out
            .retain(|&(_, item_id), _| !trees.contains(&item_id));
        for &id in trees {
            let set = self.items[id as usize].set;
            self.bump_tree(id, set);
        }
    }

    pub fn set_tree_entry(
        &mut self,
        id: u32,
        tree: Tree,
        set: u32,
        scope: u32,
        fingerprint: Fingerprint,
    ) {
        let old_set = self.items[id as usize].set;
        if old_set != set {
            self.rel.bump(DepKey::Set(set));
        }
        let tree = self.prep_tree(tree);
        if !tree.name.is_empty() {
            self.name_map.insert(tree.name.clone(), id);
        }
        let item = &mut self.items[id as usize];
        item.tree = tree;
        item.set = set;
        item.scope = scope;
        item.base_scope = scope;
        item.version += 1;
        item.alive = true;
        item.fingerprint = fingerprint;
    }

    pub fn replace_tree_full(
        &mut self,
        id: u32,
        tree: Tree,
        set: u32,
        scope: u32,
        fingerprint: Fingerprint,
    ) {
        let old_set = self.items[id as usize].set;
        self.invalidate(id, old_set);
        self.set_tree_entry(id, tree, set, scope, fingerprint);
    }

    pub fn mark_removed(&mut self, id: u32) {
        Self::clear_dead_entry(&mut self.items[id as usize]);
    }

    pub fn remove_tree(&mut self, id: u32) {
        let set = self.items[id as usize].set;
        self.invalidate(id, set);
        Self::clear_dead_entry(&mut self.items[id as usize]);
    }

    pub fn bytes(&self) -> [(&'static str, usize); 11] {
        let (nodes, tags) = self
            .items
            .iter()
            .fold((cap_bytes(&self.items), 0), |acc, item| {
                let (tree_nodes, tree_tags) = item.tree.bytes();
                (acc.0 + tree_nodes, acc.1 + tree_tags)
            });
        let rel_bytes = self.rel.bytes();
        let crag_bytes = self.crag.bytes();
        let deps = map_bytes(&self.item_deps)
            + self
                .item_deps
                .values()
                .map(|dep_list| size_of_val(&**dep_list))
                .sum::<usize>();
        let out = map_bytes(&self.item_out)
            + self
                .item_out
                .values()
                .map(|bytes| size_of_val(&**bytes))
                .sum::<usize>();
        [
            ("nodes", nodes),
            ("tags", tags),
            ("edges", rel_bytes.edges),
            ("adj", rel_bytes.adj),
            ("attrs", rel_bytes.attrs),
            ("lookups", rel_bytes.lookups),
            ("memos", crag_bytes.memos),
            ("memo_pools", crag_bytes.pools),
            ("item_deps", deps),
            ("item_out", out),
            ("symbols", self.symbols.bytes()),
        ]
    }
}
