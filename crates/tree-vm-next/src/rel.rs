use std::sync::{Arc, Mutex, RwLock};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::term::{Call, Elem, Env};
use crate::val::{Loc, Val};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DepKey {
    Tree(u32),
    Tag(u32, u32),
    Edge(u16, Loc, u16, u32),
    Set(u32),
    Index(u64, u32),
    KindPhases(u16, u16),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: Box<[Val]>,
}

#[derive(Clone, Default)]
pub struct TreeSlice {
    pub tree_ver: u32,
    pub all: Vec<Loc>,
    pub entries: Vec<(u32, Loc)>,
    pub extra_deps: Vec<(DepKey, u32)>,
}

#[derive(Clone)]
pub struct SetQuery {
    pub set_sym: u32,
    pub scope: usize,
    pub call: Call,
    pub elem: Elem,
    pub env: Env,
}

#[derive(Clone)]
pub struct SetIndex {
    pub query: SetQuery,
    pub verified_at: u32,
    pub built_phase: u16,
    pub set_ver: u32,
    pub keyed: bool,
    pub has_extra: bool,
    pub per_tree: FxHashMap<u32, TreeSlice>,
    pub buckets: FxHashMap<u32, Vec<Loc>>,
    pub all: Vec<Loc>,
}

#[derive(Clone)]
pub struct SubtreeCache {
    pub tree_ver: u32,
    pub all: Box<[Val]>,
    pub buckets: FxHashMap<u32, Box<[Loc]>>,
    pub dep_keys: Box<[(DepKey, u32)]>,
}

pub const SUBTREE_SHARDS: usize = 64;
type SubtreeShard = RwLock<FxHashMap<u64, Arc<SubtreeCache>>>;

#[derive(Clone)]
pub struct SubtreeShards(pub Arc<[SubtreeShard; SUBTREE_SHARDS]>);

impl Default for SubtreeShards {
    fn default() -> Self {
        Self(Arc::new(std::array::from_fn(|_| {
            RwLock::new(FxHashMap::default())
        })))
    }
}

#[derive(Clone, Default)]
pub struct Rel {
    pub rev: u32,
    versions: FxHashMap<DepKey, u32>,
    edges: Vec<(u16, Edge, u32)>,
    edge_ids: FxHashMap<(u16, Edge), u32>,
    adj: FxHashMap<(u16, u32, Loc), SmallVec<[u32; 2]>>,
    kind_phases: FxHashMap<u16, SmallVec<[u16; 3]>>,
    owner_edges: FxHashMap<(u16, u32), Vec<u32>>,
    pub edge_trees: FxHashSet<u32>,
    pub set_indexes: Arc<RwLock<FxHashMap<u64, Arc<SetIndex>>>>,
    pub subtree_indexes: SubtreeShards,
    index_versions: Arc<RwLock<FxHashMap<(u64, u32), u32>>>,
    index_locks: Arc<Mutex<FxHashMap<u64, Arc<Mutex<()>>>>>,
}

impl Rel {
    #[inline]
    pub fn version(&self, k: DepKey) -> u32 {
        match k {
            DepKey::Index(id, key) => self
                .index_versions
                .read()
                .expect("index_versions")
                .get(&(id, key))
                .copied()
                .unwrap_or(0),
            DepKey::Tag(t, _) => self
                .versions
                .get(&DepKey::Tree(t))
                .copied()
                .unwrap_or(0)
                .wrapping_add(self.versions.get(&k).copied().unwrap_or(0)),
            _ => self.versions.get(&k).copied().unwrap_or(0),
        }
    }

    pub fn bump_indices(&self, id: u64, keys: &FxHashSet<u32>) {
        if !keys.is_empty() {
            let mut vers = self.index_versions.write().expect("index_versions");
            for &k in keys {
                *vers.entry((id, k)).or_default() += 1;
            }
        }
    }

    pub fn index_lock(&self, id: u64) -> Arc<Mutex<()>> {
        self.index_locks
            .lock()
            .expect("index_locks")
            .entry(id)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    #[inline]
    pub fn bump(&mut self, k: DepKey) {
        *self.versions.entry(k).or_default() += 1;
        self.rev += 1;
    }

    pub fn has_edge_refs(&self, tree: u32) -> bool {
        self.edge_trees.contains(&tree)
    }
    pub fn edge_count(&self) -> usize {
        self.edges.iter().filter(|(_, _, refs)| *refs > 0).count()
    }

    pub fn intern_edge(&mut self, phase: u16, edge: Edge) -> u32 {
        let key = (phase, edge);
        if let Some(&id) = self.edge_ids.get(&key) {
            return id;
        }
        let (id, kind) = (self.edges.len() as u32, key.1.kind);
        let phases = self.kind_phases.entry(kind).or_default();
        if !phases.contains(&phase) {
            phases.push(phase);
            phases.sort_unstable();
            let notify: Vec<_> = self
                .versions
                .keys()
                .copied()
                .filter(|k| matches!(*k, DepKey::KindPhases(ek, q) if ek == kind && q >= phase))
                .collect();
            for k in notify {
                self.bump(k);
            }
        }
        self.edge_ids.insert(key.clone(), id);
        self.edges.push((key.0, key.1, 0));
        id
    }

    pub fn diff_item(&mut self, phase: u16, item: u32, new_edges: &[Edge]) -> Vec<(u32, bool)> {
        let mut seen = FxHashSet::default();
        let new_ids: Vec<u32> = new_edges
            .iter()
            .map(|e| self.intern_edge(phase, e.clone()))
            .filter(|id| seen.insert(*id))
            .collect();
        let old_ids = self
            .owner_edges
            .insert((phase, item), new_ids.clone())
            .unwrap_or_default();
        let old_set: FxHashSet<u32> = old_ids.iter().copied().collect();
        new_ids
            .iter()
            .filter(|id| !old_set.contains(id))
            .map(|&id| (id, true))
            .chain(
                old_ids
                    .iter()
                    .filter(|id| !seen.contains(id))
                    .map(|&id| (id, false)),
            )
            .collect()
    }

    pub fn retract_tree(&mut self, tree: u32) -> Vec<(u16, u32)> {
        let edge_touches = |e: &Edge| {
            e.from.tree == tree
                || e.to.tree == tree
                || e.attrs
                    .iter()
                    .any(|v| v.loc().is_some_and(|l| l.tree == tree))
        };
        let keys: Vec<(u16, u32)> = self.owner_edges.keys().copied().collect();
        let mut invalidated = Vec::new();
        for k in keys {
            if k.1 == tree {
                for id in self.owner_edges.remove(&k).unwrap_or_default() {
                    self.apply_one(id, false);
                }
                continue;
            }
            let Some(ids) = self.owner_edges.get(&k) else {
                continue;
            };
            let any = ids
                .iter()
                .any(|&id| edge_touches(&self.edges[id as usize].1));
            if any {
                let old = self.owner_edges.remove(&k).unwrap_or_default();
                let mut kept = Vec::with_capacity(old.len());
                for id in old {
                    if edge_touches(&self.edges[id as usize].1) {
                        self.apply_one(id, false);
                    } else {
                        kept.push(id);
                    }
                }
                if !kept.is_empty() {
                    self.owner_edges.insert(k, kept);
                }
                invalidated.push(k);
            }
        }
        invalidated
    }

    pub fn commit(&mut self, deltas: &[(u32, bool)]) -> usize {
        deltas
            .iter()
            .filter(|&&(id, add)| self.apply_one(id, add))
            .count()
    }

    fn apply_one(&mut self, id: u32, add: bool) -> bool {
        let (phase, edge, refs) = &mut self.edges[id as usize];
        match add {
            true => *refs += 1,
            false if *refs > 0 => *refs -= 1,
            false => return false,
        }
        if *refs != add as u32 {
            return false;
        }
        let (phase, kind, from, to) = (*phase, edge.kind, edge.from, edge.to);
        let slots: SmallVec<[(Loc, u32); 4]> = [(from, 0)]
            .into_iter()
            .chain(
                edge.attrs
                    .iter()
                    .enumerate()
                    .filter_map(|(i, v)| Some((v.loc()?, i as u32 + 1))),
            )
            .collect();
        if add {
            self.edge_trees.insert(from.tree);
            self.edge_trees.insert(to.tree);
        }
        for (at, slot) in slots {
            if add {
                self.edge_trees.insert(at.tree);
            }
            let list = self.adj.entry((kind, slot, at)).or_default();
            if add {
                list.push(id);
            } else {
                list.retain(|x| *x != id);
            }
            self.bump(DepKey::Edge(phase, at, kind, slot));
        }
        true
    }

    pub fn visible_phases(&self, kind: u16, max_phase: u16) -> SmallVec<[u16; 4]> {
        let mut out: SmallVec<[u16; 4]> = self
            .kind_phases
            .get(&kind)
            .into_iter()
            .flatten()
            .copied()
            .filter(|&p| p <= max_phase)
            .collect();
        if !out.contains(&max_phase) {
            out.push(max_phase);
        }
        out
    }

    pub fn edges(&self, kind: u16, at: Loc, slot: usize, max_phase: u16) -> SmallVec<[&Edge; 4]> {
        let mut out = SmallVec::new();
        for &id in self.adj.get(&(kind, slot as u32, at)).into_iter().flatten() {
            let (p, edge, _) = &self.edges[id as usize];
            if *p <= max_phase && !out.contains(&edge) {
                out.push(edge);
            }
        }
        out
    }
}
