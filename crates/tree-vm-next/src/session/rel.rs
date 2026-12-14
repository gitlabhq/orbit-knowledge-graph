use std::mem::{size_of, size_of_val};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Condvar, Mutex, RwLock};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::arena::{
    Id, Layout, NONE, Pool, Table, cap_bytes, hash, map_bytes, map_spill_bytes,
};
use crate::base::val::{Loc, Val};
use crate::ir::{Env, StoredQuery};
use crate::session::crag::{DepKey, Edge};

const CACHE_SHARDS: usize = 64;

pub struct LookupSlice {
    pub ver: u32,
    pub keys: Box<[u32]>,
    pub deps: Box<[(DepKey, u32)]>,
}

pub struct SubtreeSlice {
    pub ver: u32,
    pub buckets: FxHashMap<u32, Box<[Loc]>>,
    pub deps: Box<[(DepKey, u32)]>,
}

pub type SyncRow = (u32, u32, FxHashMap<u32, Vec<Loc>>, Box<[(DepKey, u32)]>);

pub struct SyncBatch {
    pub todo: Vec<(u32, u32, u32)>,
    pub dead_trees: Vec<u32>,
    pub query: StoredQuery,
    pub env: Env,
    pub keyed: bool,
    pub existed: bool,
    pub rev: u32,
    pub phase: u16,
    pub set_ver: u32,
    pub next: AtomicUsize,
    pub done: AtomicUsize,
    pub results: Mutex<Vec<SyncRow>>,
    pub finished: (Mutex<bool>, Condvar),
}

pub struct LookupTable {
    pub set_sym: u32,
    pub scope: usize,
    pub query: StoredQuery,
    pub env: Env,
    pub verified_at: u32,
    pub built_phase: u16,
    pub set_ver: u32,
    pub keyed: bool,
    pub has_extra: bool,
    pub per_tree: FxHashMap<u32, LookupSlice>,
    pub buckets: FxHashMap<u32, Vec<Loc>>,
    pub in_flight: Option<Arc<SyncBatch>>,
}

#[derive(Default)]
pub struct GenerationalCache {
    pub current: FxHashMap<u64, Arc<SubtreeSlice>>,
    pub previous: FxHashMap<u64, Arc<SubtreeSlice>>,
}

pub struct SubtreeCache {
    shards: Box<[RwLock<GenerationalCache>; CACHE_SHARDS]>,
}

impl Default for SubtreeCache {
    fn default() -> Self {
        Self {
            shards: Box::new(std::array::from_fn(|_| RwLock::default())),
        }
    }
}

impl SubtreeCache {
    pub fn get(&self, key: u64) -> Option<Arc<SubtreeSlice>> {
        let guard = self.shards[(hash(&key) as usize) & (CACHE_SHARDS - 1)]
            .read()
            .expect("subtree cache");
        guard
            .current
            .get(&key)
            .or_else(|| guard.previous.get(&key))
            .cloned()
    }

    pub fn put(&self, key: u64, slice: Arc<SubtreeSlice>) {
        let mut guard = self.shards[(hash(&key) as usize) & (CACHE_SHARDS - 1)]
            .write()
            .expect("subtree cache");
        if guard.current.len() >= 4_000 {
            guard.previous = std::mem::take(&mut guard.current);
        }
        guard.current.insert(key, slice);
    }

    pub fn bytes(&self) -> usize {
        let mut total = 0usize;
        for shard in self.shards.iter() {
            let guard = shard.read().expect("subtree cache");
            total += map_bytes(&guard.current) + map_bytes(&guard.previous);
            for slice in guard.current.values().chain(guard.previous.values()) {
                total += size_of_val(&*slice.deps)
                    + map_bytes(&slice.buckets)
                    + slice
                        .buckets
                        .values()
                        .map(|bucket| size_of_val(&**bucket))
                        .sum::<usize>();
            }
        }
        total
    }
}

#[derive(Clone, Copy, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct EdgeRec {
    pub(crate) phase: u8,
    pub(crate) kind: u8,
    pub(crate) refs: u16,
    pub(crate) from: Loc,
    pub(crate) to: Loc,
    pub(crate) attrs: Id,
}

#[derive(Clone, Copy)]
struct Adj {
    kind: u8,
    slot: u8,
    at: Loc,
    edge: u32,
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct EdgeSlotKey {
    pub kind: u8,
    pub slot: u8,
    pub at: Loc,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct PhaseVersion {
    pub phase: u8,
    pub count: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RelBytes {
    pub edges: usize,
    pub adj: usize,
    pub attrs: usize,
    pub lookups: usize,
}

type EdgeVersions = FxHashMap<EdgeSlotKey, SmallVec<[PhaseVersion; 2]>>;

pub struct Rel {
    pub rev: u32,
    pub(crate) versions: FxHashMap<DepKey, u32>,
    pub(crate) edge_vers: EdgeVersions,
    pub(crate) edges: Table<EdgeRec>,
    pub live_edges: usize,
    adj: Table<Adj>,
    pub attrs: Pool<Val>,
    pub(crate) owner_edges: FxHashMap<(u16, u32), Vec<u32>>,
    pub edge_trees: FxHashSet<u32>,
    pub lookup_tables: RwLock<FxHashMap<u64, Arc<RwLock<LookupTable>>>>,
    pub subtrees: SubtreeCache,
    pub(crate) has_unbacked_lookups: bool,
}

impl Default for Rel {
    fn default() -> Self {
        const {
            assert!(size_of::<EdgeRec>() == 24 && size_of::<Adj>() == 16);
        }
        Self {
            rev: 0,
            versions: Default::default(),
            edge_vers: Default::default(),
            edges: Table::default(),
            live_edges: 0,
            adj: Table::default(),
            attrs: Pool::new(Layout::single()),
            owner_edges: Default::default(),
            edge_trees: Default::default(),
            lookup_tables: Default::default(),
            subtrees: SubtreeCache::default(),
            has_unbacked_lookups: false,
        }
    }
}

impl Rel {
    #[inline]
    pub fn version(&self, key: DepKey) -> u32 {
        match key {
            DepKey::Edge(at, packed) => {
                let max_phase = (packed >> 16) as u8;
                let slot_key = EdgeSlotKey {
                    kind: (packed >> 8) as u8,
                    slot: packed as u8,
                    at,
                };
                self.edge_vers.get(&slot_key).map_or(0, |vers| {
                    vers.iter()
                        .filter(|entry| entry.phase <= max_phase)
                        .fold(0u32, |acc, entry| acc.wrapping_add(entry.count))
                })
            }
            DepKey::Tag(tree_id, _) => self
                .versions
                .get(&DepKey::Tree(tree_id))
                .copied()
                .unwrap_or(0)
                .wrapping_add(self.versions.get(&key).copied().unwrap_or(0)),
            _ => self.versions.get(&key).copied().unwrap_or(0),
        }
    }

    #[inline]
    pub fn bump(&mut self, key: DepKey) {
        *self.versions.entry(key).or_default() += 1;
        self.rev += 1;
    }

    pub fn lookup_table(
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

    pub(crate) fn push_restored_edge(&mut self, rec: EdgeRec) -> u32 {
        let key = (rec.phase, rec.kind, rec.from, rec.to);
        let h = hash(&key);
        self.edges
            .push(rec, h, |r| hash(&(r.phase, r.kind, r.from, r.to)), |_| true)
    }

    pub(crate) fn rebuild_adj(&mut self) {
        self.adj = Table::default();
        self.live_edges = 0;
        let count = self.edges.len() as u32;
        for edge_id in 0..count {
            let rec = *self.edges.get(edge_id);
            if rec.refs == 0 {
                continue;
            }
            self.live_edges += 1;
            let mut slots: SmallVec<[(Loc, u8); 4]> = smallvec::smallvec![(rec.from, 0)];
            for (idx, val) in self.attrs.get(rec.attrs).iter().enumerate() {
                if let Some(loc) = val.loc() {
                    slots.push((loc, idx as u8 + 1));
                }
            }
            for (at, slot) in slots {
                let h = hash(&(rec.kind, slot, at));
                self.adj.push(
                    Adj {
                        kind: rec.kind,
                        slot,
                        at,
                        edge: edge_id,
                    },
                    h,
                    |adj| hash(&(adj.kind, adj.slot, adj.at)),
                    |adj| adj.edge != NONE,
                );
            }
        }
    }

    fn intern_edge(&mut self, phase: u16, edge: Edge, src: &[Val]) -> u32 {
        let key = (phase as u8, edge.kind as u8, edge.from, edge.to);
        let h = hash(&key);
        if let Some(id) = self
            .edges
            .find(h, |rec| {
                (rec.phase, rec.kind, rec.from, rec.to) == key && self.attrs.get(rec.attrs) == src
            })
            .next()
        {
            return id;
        }
        let rec = EdgeRec {
            phase: phase as u8,
            kind: edge.kind as u8,
            refs: 0,
            from: edge.from,
            to: edge.to,
            attrs: self.attrs.push(src),
        };
        self.edges
            .push(rec, h, |r| hash(&(r.phase, r.kind, r.from, r.to)), |_| true)
    }

    pub fn diff_item(
        &mut self,
        phase: u16,
        item: u32,
        new_edges: &[Edge],
        src_vals: &Pool<Val>,
    ) -> Vec<(u32, bool)> {
        if new_edges.is_empty() && !self.owner_edges.contains_key(&(phase, item)) {
            return Vec::new();
        }
        let mut seen = FxHashSet::with_capacity_and_hasher(new_edges.len(), Default::default());
        let new_ids: Vec<u32> = new_edges
            .iter()
            .map(|&edge| self.intern_edge(phase, edge, src_vals.get(edge.attrs)))
            .filter(|id| seen.insert(*id))
            .collect();
        let old_ids = self.owner_edges.remove(&(phase, item)).unwrap_or_default();
        let old_set: FxHashSet<u32> = old_ids.iter().copied().collect();
        let deltas = new_ids
            .iter()
            .filter(|id| !old_set.contains(id))
            .map(|&id| (id, true))
            .chain(
                old_ids
                    .iter()
                    .filter(|id| !seen.contains(id))
                    .map(|&id| (id, false)),
            )
            .collect();
        if !new_ids.is_empty() {
            self.owner_edges.insert((phase, item), new_ids);
        }
        deltas
    }

    pub fn retract_trees(&mut self, trees: &FxHashSet<u32>) -> Vec<(u16, u32)> {
        if trees.is_empty() || self.owner_edges.is_empty() {
            for tree_id in trees {
                self.edge_trees.remove(tree_id);
            }
            return Vec::new();
        }
        let mut invalidated = Vec::new();
        let mut owners = std::mem::take(&mut self.owner_edges);
        owners.retain(|&owner_key, ids| {
            let mut hit = false;
            ids.retain(|&id| {
                let rec = *self.edges.get(id);
                let drop_edge = trees.contains(&owner_key.1)
                    || trees.contains(&rec.from.tree)
                    || trees.contains(&rec.to.tree)
                    || self
                        .attrs
                        .get(rec.attrs)
                        .iter()
                        .any(|val| val.loc().is_some_and(|loc| trees.contains(&loc.tree)));
                if drop_edge {
                    self.apply_one(id, false);
                    hit = true;
                }
                !drop_edge
            });
            if hit && !trees.contains(&owner_key.1) {
                invalidated.push(owner_key);
            }
            !ids.is_empty()
        });
        self.owner_edges = owners;
        for tree_id in trees {
            self.edge_trees.remove(tree_id);
        }
        invalidated
    }

    pub fn retract_tree(&mut self, tree_id: u32) -> Vec<(u16, u32)> {
        let mut trees = FxHashSet::default();
        trees.insert(tree_id);
        self.retract_trees(&trees)
    }

    pub fn commit(&mut self, deltas: &[(u32, bool)]) -> usize {
        deltas
            .iter()
            .filter(|&&(id, add)| self.apply_one(id, add))
            .count()
    }

    fn apply_one(&mut self, id: u32, add: bool) -> bool {
        let rec = self.edges.get_mut(id);
        if !add && rec.refs == 0 {
            return false;
        }
        rec.refs = if add {
            rec.refs.saturating_add(1)
        } else {
            rec.refs - 1
        };
        if rec.refs != add as u16 {
            return false;
        }
        self.live_edges = self
            .live_edges
            .wrapping_add(if add { 1 } else { usize::MAX });
        let rec = *rec;
        let mut slots: SmallVec<[(Loc, u8); 4]> = smallvec::smallvec![(rec.from, 0)];
        for (idx, val) in self.attrs.get(rec.attrs).iter().enumerate() {
            if let Some(loc) = val.loc() {
                slots.push((loc, idx as u8 + 1));
            }
        }
        if add {
            self.edge_trees.extend([rec.from.tree, rec.to.tree]);
        }
        for (at, slot) in slots {
            let h = hash(&(rec.kind, slot, at));
            if add {
                self.edge_trees.insert(at.tree);
                self.adj.push(
                    Adj {
                        kind: rec.kind,
                        slot,
                        at,
                        edge: id,
                    },
                    h,
                    |adj| hash(&(adj.kind, adj.slot, adj.at)),
                    |adj| adj.edge != NONE,
                );
            } else {
                let adj_id = self
                    .adj
                    .find(h, |adj| {
                        (adj.kind, adj.slot, adj.at) == (rec.kind, slot, at) && adj.edge == id
                    })
                    .next();
                if let Some(adj_id) = adj_id {
                    self.adj.get_mut(adj_id).edge = NONE;
                    self.adj.remove(adj_id, h);
                }
            }
            let slot_key = EdgeSlotKey {
                kind: rec.kind,
                slot,
                at,
            };
            let versions = self.edge_vers.entry(slot_key).or_default();
            match versions.iter_mut().find(|entry| entry.phase == rec.phase) {
                Some(entry) => entry.count += 1,
                None => versions.push(PhaseVersion {
                    phase: rec.phase,
                    count: 1,
                }),
            }
            self.rev += 1;
        }
        true
    }

    pub fn edges(
        &self,
        kind: u16,
        at: Loc,
        slot: usize,
        max_phase: u16,
    ) -> SmallVec<[(Loc, &[Val]); 4]> {
        let kind_u8 = kind as u8;
        let slot_u8 = slot as u8;
        let max_phase_u8 = max_phase as u8;
        let mut adj_ids: SmallVec<[u32; 8]> = self
            .adj
            .find(hash(&(kind_u8, slot_u8, at)), |adj| {
                (adj.kind, adj.slot, adj.at) == (kind_u8, slot_u8, at)
            })
            .collect();
        adj_ids.reverse();
        let mut out: SmallVec<[(Loc, &[Val]); 4]> = SmallVec::new();
        for adj_id in adj_ids {
            let rec = *self.edges.get(self.adj.get(adj_id).edge);
            if rec.phase <= max_phase_u8 {
                let row = (rec.to, self.attrs.get(rec.attrs));
                if !out.contains(&row) {
                    out.push(row);
                }
            }
        }
        out
    }

    pub fn bytes(&self) -> RelBytes {
        let edges = self.edges.bytes()
            + map_bytes(&self.owner_edges)
            + self.owner_edges.values().map(cap_bytes).sum::<usize>();
        let adj = self.adj.bytes()
            + map_spill_bytes(&self.edge_vers)
            + map_bytes(&self.versions)
            + self.edge_trees.capacity() * 5;
        let table_bytes: usize = self
            .lookup_tables
            .read()
            .expect("lookup_tables")
            .values()
            .map(|slot| {
                let table = slot.read().expect("lookup_table");
                map_bytes(&table.buckets)
                    + map_bytes(&table.per_tree)
                    + table.buckets.values().map(cap_bytes).sum::<usize>()
                    + table
                        .per_tree
                        .values()
                        .map(|slice| size_of_val(&*slice.keys) + size_of_val(&*slice.deps))
                        .sum::<usize>()
            })
            .sum();
        RelBytes {
            edges,
            adj,
            attrs: self.attrs.bytes(),
            lookups: table_bytes + self.subtrees.bytes(),
        }
    }
}
