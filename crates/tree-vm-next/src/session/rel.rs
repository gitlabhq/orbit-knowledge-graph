use std::io;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Condvar, Mutex, RwLock};

use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals};
use crate::base::{Cache, map_bytes};
use crate::sst::{LsmTable, MemoryBudget, SstStore, TableProfile, from_bytes, to_bytes};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DepKey {
    Source(u32),
    Tree(u32),
    Tag(u32, Sym),
    Edge(EdgeSlotKey, u16),
    Set(Sym),
    LookupKey(u64, Sym),
}

impl DepKey {
    #[inline]
    pub fn edge(phase: u16, at: Loc, kind: u16, slot: u32) -> Self {
        Self::Edge(
            EdgeSlotKey {
                at,
                kind,
                slot: slot as u8,
            },
            phase,
        )
    }

    #[inline]
    pub fn lookup_key(table_id: u64, key: Sym) -> Self {
        Self::LookupKey(table_id, key)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Edge {
    pub phase: u16,
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: SmallVec<[Val; 4]>,
}

impl Edge {
    fn touches_any(&self, trees: &FxHashSet<u32>) -> bool {
        trees.contains(&self.from.tree)
            || trees.contains(&self.to.tree)
            || self
                .attrs
                .iter()
                .any(|v| v.loc().is_some_and(|l| trees.contains(&l.tree)))
    }
}

pub(crate) const EDGES_TABLE: &str = "edges";
pub(crate) const KV_TABLE: &str = "kv";
pub(crate) const EDGES_PREFIX: usize = 11;

pub(crate) fn kv_u32(tag: u8, id: u32) -> [u8; 5] {
    let mut key = [0u8; 5];
    key[0] = tag;
    key[1..5].copy_from_slice(&id.to_be_bytes());
    key
}

pub(crate) fn kv_phase_item(tag: u8, phase: u16, id: u32) -> [u8; 7] {
    let mut key = [0u8; 7];
    key[0] = tag;
    key[1..3].copy_from_slice(&phase.to_be_bytes());
    key[3..7].copy_from_slice(&id.to_be_bytes());
    key
}

pub(crate) struct LookupSlice {
    pub ver: u32,
    pub keys: Box<[Sym]>,
    pub deps: Box<[(DepKey, u32)]>,
}

pub(crate) struct SubtreeSlice {
    pub ver: u32,
    pub buckets: FxHashMap<Sym, Box<[Loc]>>,
    pub deps: Box<[(DepKey, u32)]>,
}

impl SubtreeSlice {
    pub fn approx_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + map_bytes(&self.buckets)
            + self
                .buckets
                .values()
                .map(|locs| std::mem::size_of_val(&**locs))
                .sum::<usize>()
            + std::mem::size_of_val(&*self.deps)
    }
}

#[derive(Clone, Debug, Hash)]
pub(crate) struct LookupQuery {
    pub pat: u32,
    pub pat_caps: SmallVec<[Vals; 2]>,
    pub by: Option<(u32, SmallVec<[Vals; 2]>)>,
    pub stop: Option<(u32, SmallVec<[Vals; 2]>)>,
    pub stop_kinds: SmallVec<[Sym; 2]>,
}

pub(crate) type SyncRow = (u32, u32, FxHashMap<Sym, Vec<Loc>>, Box<[(DepKey, u32)]>);

pub(crate) struct SyncBatch {
    pub todo: Vec<(u32, u32, u32)>,
    pub dead_trees: Vec<u32>,
    pub query: LookupQuery,
    pub keyed: bool,
    pub rev: u32,
    pub phase: u16,
    pub set_ver: u32,
    pub next: AtomicUsize,
    pub done: AtomicUsize,
    pub results: Mutex<Vec<SyncRow>>,
    pub finished: (Mutex<bool>, Condvar),
}

impl SyncBatch {
    pub fn signal_done(&self) {
        let (lock, cv) = &self.finished;
        if let Ok(mut done) = lock.lock() {
            *done = true;
            cv.notify_all();
        }
    }
}

pub(crate) struct LookupTable {
    pub set_sym: Sym,
    pub scope: usize,
    pub query: LookupQuery,
    pub verified_at: u32,
    pub built_phase: Option<u16>,
    pub set_ver: u32,
    pub keyed: bool,
    pub has_extra: bool,
    pub per_tree: FxHashMap<u32, LookupSlice>,
    pub buckets: FxHashMap<Sym, Vec<Loc>>,
    pub in_flight: Option<Arc<SyncBatch>>,
}

fn default_subtrees() -> Cache<u64, SubtreeSlice> {
    Cache::new(MemoryBudget::default().subtree_cache_bytes())
}

fn edge_prefix(kind: u16, slot: u8, at: Loc, phase: u16) -> [u8; 13] {
    let mut out = [0u8; 13];
    out[0..2].copy_from_slice(&kind.to_be_bytes());
    out[2] = slot;
    out[3..7].copy_from_slice(&at.tree.to_be_bytes());
    out[7..11].copy_from_slice(&at.node.to_be_bytes());
    out[11..13].copy_from_slice(&phase.to_be_bytes());
    out
}

fn edge_slot_key(edge: &Edge, at: Loc, slot: u8) -> Vec<u8> {
    let mut key = edge_prefix(edge.kind, slot, at, edge.phase).to_vec();
    key.extend_from_slice(&to_bytes(&(edge.from, edge.to, &edge.attrs)));
    key
}

fn backptr_key(ref_tree: u32, owner_phase: u16, owner_tree: u32) -> [u8; 11] {
    let mut key = [0u8; 11];
    key[0] = b'B';
    key[1..5].copy_from_slice(&ref_tree.to_be_bytes());
    key[5..7].copy_from_slice(&owner_phase.to_be_bytes());
    key[7..11].copy_from_slice(&owner_tree.to_be_bytes());
    key
}

fn ref_tree_set<'a>(owner: u32, edges: impl Iterator<Item = &'a Edge>) -> FxHashSet<u32> {
    let mut set = FxHashSet::default();
    for edge in edges {
        set.extend([edge.from.tree, edge.to.tree]);
        set.extend(edge.attrs.iter().filter_map(|v| v.loc().map(|l| l.tree)));
    }
    if !set.is_empty() {
        set.insert(owner);
    }
    set
}

fn update_owner_edges(
    kv: &mut LsmTable,
    phase: u16,
    owner: u32,
    old_refs: &FxHashSet<u32>,
    new_edges: &[&Edge],
) {
    let key = kv_phase_item(b'W', phase, owner).to_vec();
    if new_edges.is_empty() {
        kv.delete(key);
    } else {
        kv.put(key, to_bytes(new_edges));
    }
    let new_refs = ref_tree_set(owner, new_edges.iter().copied());
    for &tree_id in new_refs.difference(old_refs) {
        kv.put(backptr_key(tree_id, phase, owner).to_vec(), Vec::new());
    }
    for &tree_id in old_refs.difference(&new_refs) {
        kv.delete(backptr_key(tree_id, phase, owner).to_vec());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EdgeSlotKey {
    pub at: Loc,
    pub kind: u16,
    pub slot: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseVersion {
    pub phase: u16,
    pub count: u32,
}

#[derive(Serialize, Deserialize)]
pub struct Rel {
    pub rev: u32,
    pub(crate) versions: FxHashMap<DepKey, u32>,
    pub(crate) edge_vers: FxHashMap<EdgeSlotKey, SmallVec<[PhaseVersion; 2]>>,
    pub live_edges: usize,
    pub edge_trees: FxHashSet<u32>,
    #[serde(skip)]
    pub(crate) lookup_tables: RwLock<FxHashMap<u64, Arc<RwLock<LookupTable>>>>,
    #[serde(skip, default = "default_subtrees")]
    pub(crate) subtrees: Cache<u64, SubtreeSlice>,
    #[serde(skip)]
    pub(crate) has_unbacked_lookups: bool,
}

impl Default for Rel {
    fn default() -> Self {
        Self::with_subtree_budget(MemoryBudget::default().subtree_cache_bytes())
    }
}

impl Rel {
    pub(crate) fn with_subtree_budget(subtree_budget: usize) -> Self {
        Self {
            rev: 0,
            versions: FxHashMap::default(),
            edge_vers: FxHashMap::default(),
            live_edges: 0,
            edge_trees: FxHashSet::default(),
            lookup_tables: RwLock::default(),
            subtrees: Cache::new(subtree_budget),
            has_unbacked_lookups: false,
        }
    }
    pub fn version_count(&self) -> usize {
        self.versions.len()
    }

    pub fn edge_version_count(&self) -> usize {
        self.edge_vers.len()
    }

    #[inline]
    pub fn version(&self, key: DepKey) -> u32 {
        match key {
            DepKey::Edge(slot_key, max_phase) => self.edge_vers.get(&slot_key).map_or(0, |vers| {
                vers.iter()
                    .filter(|e| e.phase <= max_phase)
                    .fold(0u32, |acc, e| acc.max(e.count))
            }),
            DepKey::Tag(tree_id, _) => self
                .versions
                .get(&DepKey::Tree(tree_id))
                .copied()
                .unwrap_or(0)
                .max(self.versions.get(&key).copied().unwrap_or(0)),
            _ => self.versions.get(&key).copied().unwrap_or(0),
        }
    }

    #[inline]
    pub fn bump(&mut self, key: DepKey) {
        self.rev = self.rev.wrapping_add(1).max(1);
        self.versions.insert(key, self.rev);
    }

    pub fn prune_trees(&mut self, removed: &FxHashSet<u32>) {
        if removed.is_empty() {
            return;
        }
        let before = self.versions.len() + self.edge_vers.len();
        self.versions.retain(|key, _| match *key {
            DepKey::Source(tree_id)
            | DepKey::Tree(tree_id)
            | DepKey::Tag(tree_id, _)
            | DepKey::Edge(
                EdgeSlotKey {
                    at: Loc { tree: tree_id, .. },
                    ..
                },
                _,
            ) => !removed.contains(&tree_id),
            DepKey::Set(_) | DepKey::LookupKey(_, _) => true,
        });
        self.edge_vers
            .retain(|slot_key, _| !removed.contains(&slot_key.at.tree));
        for tree_id in removed {
            self.edge_trees.remove(tree_id);
        }
        if self.versions.len() + self.edge_vers.len() != before {
            self.rev = self.rev.wrapping_add(1).max(1);
        }
    }

    pub(crate) fn lookup_table(
        &self,
        id: u64,
        init: impl FnOnce() -> LookupTable,
    ) -> Arc<RwLock<LookupTable>> {
        if let Some(slot) = self.lookup_tables.read().expect("lookup_tables").get(&id) {
            return slot.clone();
        }
        self.lookup_tables
            .write()
            .expect("lookup_tables")
            .entry(id)
            .or_insert_with(|| Arc::new(RwLock::new(init())))
            .clone()
    }

    pub fn diff_item(
        &mut self,
        store: &mut SstStore,
        phase: u16,
        item: u32,
        new_edges: &[Edge],
    ) -> io::Result<Vec<(Edge, bool)>> {
        let kv = store.table(KV_TABLE, TableProfile::default())?;
        let key = kv_phase_item(b'W', phase, item);
        let old_list = kv
            .get_with(&key, from_bytes::<Vec<Edge>>)?
            .transpose()?
            .unwrap_or_default();
        if new_edges.is_empty() && old_list.is_empty() {
            return Ok(Vec::new());
        }
        let old_set: FxHashSet<Edge> = old_list.into_iter().collect();
        let new_set: FxHashSet<Edge> = new_edges
            .iter()
            .cloned()
            .map(|mut edge| {
                edge.phase = phase;
                edge
            })
            .collect();
        if old_set == new_set {
            return Ok(Vec::new());
        }
        let old_refs = ref_tree_set(item, old_set.iter());
        let stored: Vec<&Edge> = new_set.iter().collect();
        update_owner_edges(kv, phase, item, &old_refs, &stored);
        Ok(new_set
            .difference(&old_set)
            .map(|e| (e.clone(), true))
            .chain(old_set.difference(&new_set).map(|e| (e.clone(), false)))
            .collect())
    }

    pub fn retract_trees(
        &mut self,
        store: &mut SstStore,
        trees: &FxHashSet<u32>,
    ) -> io::Result<Vec<(u16, u32)>> {
        if trees.is_empty() {
            return Ok(Vec::new());
        }
        let mut affected = FxHashSet::default();
        let kv = store.table(KV_TABLE, TableProfile::default())?;
        for &tree_id in trees {
            kv.for_each_prefix(&kv_u32(b'B', tree_id), |key, _| {
                if key.len() == 11 {
                    let phase = u16::from_be_bytes(key[5..7].try_into().expect("phase"));
                    let owner = u32::from_be_bytes(key[7..11].try_into().expect("owner"));
                    affected.insert((phase, owner));
                }
                Ok(())
            })?;
        }
        let mut invalidated = Vec::new();
        for (phase, owner) in affected {
            let kv = store.table(KV_TABLE, TableProfile::default())?;
            let list = kv
                .get_with(&kv_phase_item(b'W', phase, owner), from_bytes::<Vec<Edge>>)?
                .transpose()?
                .unwrap_or_default();
            let (dropped, kept): (Vec<_>, Vec<_>) = list
                .into_iter()
                .partition(|edge| trees.contains(&owner) || edge.touches_any(trees));
            if dropped.is_empty() {
                continue;
            }
            let old_refs = ref_tree_set(owner, kept.iter().chain(dropped.iter()));
            let kept_refs: Vec<&Edge> = kept.iter().collect();
            update_owner_edges(kv, phase, owner, &old_refs, &kept_refs);
            for edge in &dropped {
                self.apply_one(store, edge, false)?;
            }
            if !trees.contains(&owner) {
                invalidated.push((phase, owner));
            }
        }
        for tree_id in trees {
            self.edge_trees.remove(tree_id);
        }
        Ok(invalidated)
    }

    pub fn commit(&mut self, store: &mut SstStore, deltas: &[(Edge, bool)]) -> io::Result<usize> {
        let mut flips = 0;
        for (edge, add) in deltas {
            flips += usize::from(self.apply_one(store, edge, *add)?);
        }
        Ok(flips)
    }

    fn apply_one(&mut self, store: &mut SstStore, edge: &Edge, add: bool) -> io::Result<bool> {
        let edges = store.table(EDGES_TABLE, TableProfile::prefix(EDGES_PREFIX))?;
        let key0 = edge_slot_key(edge, edge.from, 0);
        let old_refs = edges
            .get_with(&key0, from_bytes::<u32>)?
            .transpose()?
            .unwrap_or(0);
        if !add && old_refs == 0 {
            return Ok(false);
        }
        let new_refs = if add {
            old_refs.saturating_add(1)
        } else {
            old_refs - 1
        };
        if new_refs > 0 {
            edges.put(key0, to_bytes(&new_refs));
        } else {
            edges.delete(key0);
        }
        if !((add && old_refs == 0) || (!add && new_refs == 0)) {
            return Ok(false);
        }
        self.live_edges = self
            .live_edges
            .wrapping_add(if add { 1 } else { usize::MAX });
        if add {
            self.edge_trees.insert(edge.to.tree);
        }
        let slots = std::iter::once((edge.from, 0u8)).chain(
            edge.attrs
                .iter()
                .enumerate()
                .filter_map(|(pos, val)| val.loc().map(|loc| (loc, pos as u8 + 1))),
        );
        for (at, slot) in slots {
            if slot > 0 {
                let slot_key = edge_slot_key(edge, at, slot);
                if add {
                    edges.put(slot_key, Vec::new());
                } else {
                    edges.delete(slot_key);
                }
            }
            if add {
                self.edge_trees.insert(at.tree);
            }
            let phase = edge.phase;
            let key = EdgeSlotKey {
                at,
                kind: edge.kind,
                slot,
            };
            self.rev = self.rev.wrapping_add(1).max(1);
            let vers = self.edge_vers.entry(key).or_default();
            match vers.iter_mut().find(|e| e.phase == phase) {
                Some(entry) => entry.count = self.rev,
                None => vers.push(PhaseVersion {
                    phase,
                    count: self.rev,
                }),
            }
        }
        Ok(true)
    }

    pub fn edges(
        &self,
        store: &SstStore,
        kind: u16,
        at: Loc,
        slot: usize,
        max_phase: u16,
    ) -> SmallVec<[(Loc, SmallVec<[Val; 4]>); 4]> {
        let slot_key = EdgeSlotKey {
            at,
            kind,
            slot: slot as u8,
        };
        let phases = self.edge_vers.get(&slot_key).map_or(0, |vers| {
            vers.iter().filter(|e| e.phase <= max_phase).count()
        });
        let Some(tbl) = (phases > 0).then(|| store.get_table(EDGES_TABLE)).flatten() else {
            return SmallVec::new();
        };
        let dedup = slot > 0 || phases > 1;
        let start = edge_prefix(kind, slot as u8, at, 0);
        let mut out: SmallVec<[(Loc, SmallVec<[Val; 4]>); 4]> = SmallVec::new();
        let mut seen: FxHashSet<(Loc, SmallVec<[Val; 4]>)> = FxHashSet::default();
        let mut visit = |key: &[u8], _: &[u8]| -> io::Result<()> {
            if key.len() > 13 {
                let (_, to, attrs): (Loc, Loc, SmallVec<[Val; 4]>) = from_bytes(&key[13..])?;
                if !dedup || seen.insert((to, attrs.clone())) {
                    out.push((to, attrs));
                }
            }
            Ok(())
        };
        if max_phase < u16::MAX {
            let end = edge_prefix(kind, slot as u8, at, max_phase + 1);
            tbl.for_each_range(&start, Some(&end), &mut visit)
        } else {
            tbl.for_each_prefix(&start[..EDGES_PREFIX], &mut visit)
        }
        .expect("edges scan");
        out
    }
}
