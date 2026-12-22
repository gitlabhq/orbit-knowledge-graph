use std::io;
use std::sync::atomic::{AtomicU16, AtomicUsize};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::map_bytes;
use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals};
use crate::sst::{LsmTable, SstStore, TableProfile, from_bytes, to_bytes};

#[inline]
pub fn kind_tag(sym: Sym) -> u16 {
    if sym.is_empty() {
        return 0;
    }
    let h =
        sym.0[0].wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ sym.0[1].wrapping_mul(0xbf58_476d_1ce4_e5b9);
    ((h ^ (h >> 32) ^ (h >> 16)) as u16).max(1)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DepKey {
    Source(u32),
    Tree(u32),
    Tag(u32, Sym),
    Edge(u32, u16, u16, u8, u16),
    Set(Sym, u32),
    LookupKey(u64, Sym),
}

impl DepKey {
    #[inline]
    pub fn edge(phase: u16, tree: u32, kind: u16, slot: u8, from_kind: u16) -> Self {
        Self::Edge(
            tree,
            kind,
            phase,
            slot,
            if slot == 0 { from_kind } else { 0 },
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Edge {
    pub phase: u16,
    pub kind: u16,
    pub from_kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: SmallVec<[Val; 1]>,
}

impl Edge {
    fn trees(&self) -> impl Iterator<Item = u32> + '_ {
        [self.from.tree, self.to.tree]
            .into_iter()
            .chain(self.attrs.iter().filter_map(|v| v.loc().map(|l| l.tree)))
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
    pub last_used_phase: AtomicU16,
    pub set_ver: u32,
    pub keyed: bool,
    pub has_extra: bool,
    pub per_tree: FxHashMap<u32, LookupSlice>,
    pub buckets: FxHashMap<Sym, Vec<Loc>>,
    pub in_flight: Option<Arc<SyncBatch>>,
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

type ExtraKeys = SmallVec<[(Loc, u8, Vec<u8>); 2]>;

fn encode_edge_keys(edge: &Edge) -> (Vec<u8>, ExtraKeys) {
    let tail = to_bytes(&(edge.from, edge.to, &edge.attrs));
    let key = |slot, at| {
        let mut out = Vec::with_capacity(13 + tail.len());
        out.extend_from_slice(&edge_prefix(edge.kind, slot, at, edge.phase));
        out.extend_from_slice(&tail);
        out
    };
    let extra = edge
        .attrs
        .iter()
        .enumerate()
        .filter_map(|(i, v)| v.loc().map(|at| (at, i as u8 + 1, key(i as u8 + 1, at))))
        .collect();
    (key(0, edge.from), extra)
}

fn backptr_key(ref_tree: u32, owner_phase: u16, owner_tree: u32) -> [u8; 11] {
    let mut key = [0u8; 11];
    key[0] = b'B';
    key[1..5].copy_from_slice(&ref_tree.to_be_bytes());
    key[5..7].copy_from_slice(&owner_phase.to_be_bytes());
    key[7..11].copy_from_slice(&owner_tree.to_be_bytes());
    key
}

fn ref_trees(owner: u32, edges: &[Edge]) -> SmallVec<[u32; 4]> {
    let mut out: SmallVec<[u32; 4]> = edges
        .iter()
        .flat_map(Edge::trees)
        .filter(|&t| t != owner)
        .collect();
    if !edges.is_empty() {
        out.push(owner);
        out.sort_unstable();
        out.dedup();
    }
    out
}

fn load_edges(kv: &LsmTable, key: &[u8]) -> io::Result<Vec<Edge>> {
    Ok(kv
        .get_with(key, from_bytes::<Vec<Edge>>)?
        .transpose()?
        .unwrap_or_default())
}

pub(crate) type PreparedEdges = (Vec<Edge>, Option<Vec<u8>>, SmallVec<[u32; 4]>);

pub(crate) fn prepare_edges(phase: u16, owner: u32, mut edges: Vec<Edge>) -> PreparedEdges {
    edges.iter_mut().for_each(|e| e.phase = phase);
    edges.sort_unstable();
    edges.dedup();
    let w_bytes = (!edges.is_empty()).then(|| to_bytes(&edges));
    let refs = ref_trees(owner, &edges);
    (edges, w_bytes, refs)
}

pub(crate) fn diff_prepared(
    kv: &mut LsmTable,
    phase: u16,
    item: u32,
    (new, w_bytes, refs): PreparedEdges,
    cold: bool,
    deltas: &mut Vec<(Edge, bool)>,
) -> io::Result<()> {
    let w_key = kv_phase_item(b'W', phase, item);
    let mut old = (!cold)
        .then(|| load_edges(kv, &w_key))
        .transpose()?
        .unwrap_or_default();
    old.sort_unstable();
    old.dedup();
    if old == new {
        return Ok(());
    }
    kv.write_mem(w_key.to_vec(), w_bytes);
    let old_refs = ref_trees(item, &old);
    for (src, dst, add) in [(&refs, &old_refs, true), (&old_refs, &refs, false)] {
        for &t in src {
            if dst.binary_search(&t).is_err() {
                kv.write_mem(backptr_key(t, phase, item).to_vec(), add.then(Vec::new));
            }
        }
    }
    for e in &old {
        if new.binary_search(e).is_err() {
            deltas.push((e.clone(), false));
        }
    }
    for e in new {
        if old.binary_search(&e).is_err() {
            deltas.push((e, true));
        }
    }
    Ok(())
}

type EdgeVerKey = (u32, u16, u8, u16);
type PhaseRevs = SmallVec<[(u16, u32); 2]>;

#[derive(Default, Serialize, Deserialize)]
pub struct Rel {
    pub rev: u32,
    pub versions: FxHashMap<DepKey, u32>,
    pub edge_vers: FxHashMap<EdgeVerKey, PhaseRevs>,
    pub live_edges: usize,
    pub edge_trees: FxHashSet<u32>,
    pub wild_kind_trees: FxHashSet<u32>,
    #[serde(skip)]
    pub(crate) lookup_tables: RwLock<FxHashMap<u64, Arc<RwLock<LookupTable>>>>,
}

impl Rel {
    #[inline]
    pub fn version(&self, key: DepKey) -> u32 {
        match key {
            DepKey::Edge(tree, kind, max_phase, slot, from_kind) => {
                let fk = if slot == 0 && !self.wild_kind_trees.contains(&tree) {
                    from_kind
                } else {
                    0
                };
                self.edge_vers
                    .get(&(tree, kind, slot, fk))
                    .map_or(0, |vers| {
                        vers.iter()
                            .filter(|&&(phase, _)| phase <= max_phase)
                            .fold(0u32, |acc, &(_, rev)| acc.max(rev))
                    })
            }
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

    pub fn widen_edge_kinds(&mut self, tree: u32) {
        if !self.edge_trees.contains(&tree) || !self.wild_kind_trees.insert(tree) {
            return;
        }
        let mut moved = Vec::new();
        self.edge_vers.retain(|&k, v| {
            if k.0 == tree && k.3 != 0 {
                moved.push((k, std::mem::take(v)));
                false
            } else {
                true
            }
        });
        for ((t, kind, slot, _), vers) in moved {
            let dst = self.edge_vers.entry((t, kind, slot, 0)).or_default();
            for (phase, rev) in vers {
                if let Some(entry) = dst.iter_mut().find(|(p, _)| *p == phase) {
                    entry.1 = entry.1.max(rev);
                } else {
                    dst.push((phase, rev));
                }
            }
        }
    }

    pub fn prune_trees(&mut self, removed: &FxHashSet<u32>) {
        if removed.is_empty() {
            return;
        }
        let before = self.versions.len() + self.edge_vers.len();
        self.versions.retain(|key, _| match *key {
            DepKey::Source(t) | DepKey::Tree(t) | DepKey::Tag(t, _) => !removed.contains(&t),
            _ => true,
        });
        self.edge_vers
            .retain(|&(tree, _, _, _), _| !removed.contains(&tree));
        self.edge_trees.retain(|t| !removed.contains(t));
        self.wild_kind_trees.retain(|t| !removed.contains(t));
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
        let (mut removed, mut invalidated) = (Vec::new(), Vec::new());
        for (phase, owner) in affected {
            let kept = if trees.contains(&owner) {
                Vec::new()
            } else {
                load_edges(kv, &kv_phase_item(b'W', phase, owner))?
                    .into_iter()
                    .filter(|e| !e.trees().any(|t| trees.contains(&t)))
                    .collect()
            };
            let before = removed.len();
            let prep = prepare_edges(phase, owner, kept);
            diff_prepared(kv, phase, owner, prep, false, &mut removed)?;
            if removed.len() > before && !trees.contains(&owner) {
                invalidated.push((phase, owner));
            }
        }
        self.commit_with(store, &removed, false)?;
        self.edge_trees.retain(|t| !trees.contains(t));
        Ok(invalidated)
    }

    pub fn commit_with(
        &mut self,
        store: &mut SstStore,
        deltas: &[(Edge, bool)],
        mem_only: bool,
    ) -> io::Result<usize> {
        let edges = store.table(EDGES_TABLE, TableProfile::prefix(EDGES_PREFIX))?;
        let mut flips = 0;
        let mut commit_rev = 0u32;
        for chunk in deltas.chunks(8192) {
            let keys: Vec<_> = chunk
                .par_iter()
                .with_min_len(256)
                .map(|(e, _)| encode_edge_keys(e))
                .collect();
            for ((edge, add), (key0, extra)) in chunk.iter().zip(keys) {
                let add = *add;
                let old_refs = if mem_only {
                    edges.get_mem_with(&key0, from_bytes::<u32>)
                } else {
                    edges.get_with(&key0, from_bytes::<u32>)?
                }
                .transpose()?
                .unwrap_or(0);
                let new_refs = match (add, old_refs) {
                    (true, n) => n.saturating_add(1),
                    (false, 0) => continue,
                    (false, n) => n - 1,
                };
                let val = match new_refs {
                    0 => None,
                    1..128 => Some(vec![new_refs as u8]),
                    n => Some(to_bytes(&n)),
                };
                edges.write_mem(key0, val);
                if !((add && old_refs == 0) || (!add && new_refs == 0)) {
                    continue;
                }
                flips += 1;
                if commit_rev == 0 {
                    self.rev = self.rev.wrapping_add(1).max(1);
                    commit_rev = self.rev;
                }
                self.live_edges = self
                    .live_edges
                    .wrapping_add(if add { 1 } else { usize::MAX });
                if add {
                    self.edge_trees.extend(edge.trees());
                }
                let mut bump_edge = |tree: u32, slot: u8, from_kind: u16| {
                    let fk = if slot == 0 && !self.wild_kind_trees.contains(&tree) {
                        from_kind
                    } else {
                        0
                    };
                    let vers = self
                        .edge_vers
                        .entry((tree, edge.kind, slot, fk))
                        .or_default();
                    if let Some(entry) = vers.iter_mut().find(|(p, _)| *p == edge.phase) {
                        entry.1 = commit_rev;
                    } else {
                        vers.push((edge.phase, commit_rev));
                    }
                };
                bump_edge(edge.from.tree, 0, edge.from_kind);
                for (at, slot, key) in extra {
                    edges.write_mem(key, add.then(Vec::new));
                    bump_edge(at.tree, slot, 0);
                }
            }
        }
        Ok(flips)
    }

    pub fn edges(
        &self,
        store: &SstStore,
        kind: u16,
        at: Loc,
        slot: usize,
        from_kind: u16,
        max_phase: u16,
    ) -> SmallVec<[(Loc, SmallVec<[Val; 1]>); 4]> {
        let fk = if slot == 0 && !self.wild_kind_trees.contains(&at.tree) {
            from_kind
        } else {
            0
        };
        let phases = self
            .edge_vers
            .get(&(at.tree, kind, slot as u8, fk))
            .map_or(0, |vers| {
                vers.iter().filter(|&&(p, _)| p <= max_phase).count()
            });
        let Some(tbl) = (phases > 0).then(|| store.get_table(EDGES_TABLE)).flatten() else {
            return SmallVec::new();
        };
        let dedup = slot > 0 || phases > 1;
        let start = edge_prefix(kind, slot as u8, at, 0);
        let mut out: SmallVec<[(Loc, SmallVec<[Val; 1]>); 4]> = SmallVec::new();
        let mut seen: FxHashSet<(Loc, SmallVec<[Val; 1]>)> = FxHashSet::default();
        let mut visit = |key: &[u8], _: &[u8]| -> io::Result<()> {
            if key.len() > 13 {
                let (_, to, attrs): (Loc, Loc, SmallVec<[Val; 1]>) = from_bytes(&key[13..])?;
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
