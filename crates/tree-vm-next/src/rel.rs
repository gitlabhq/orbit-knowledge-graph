use std::sync::{Arc, Mutex, RwLock};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::val::{Loc, Val};

/// Every versioned dependency leaf in the VM.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DepKey {
    /// A single tree's structural revision.
    Tree(u32),
    /// Tag-granular revision: `(tree_id, tag_key)`.
    Tag(u32, u32),
    /// Stratified, node-granular Z-set edge bucket: `(producer_phase, at_loc, edge_kind, slot)`.
    Edge(u16, Loc, u16, u32),
    /// Tree-set membership / coarse revision.
    Set(u32),
    /// Key-granular monoidal set-index bucket: `(index_id, key_sym)`.
    Index(u64, u32),
    /// Tracks whether a brand-new phase `<= max_phase` started emitting `edge_kind`.
    KindPhases(u16, u16),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: Box<[Val]>,
}

/// Per-tree contribution to a monoidal set index (`reach(set, pat, by:, key:)`).
#[derive(Clone, Default)]
pub struct TreeSlice {
    pub tree_ver: u32,
    pub all: Vec<Loc>,
    pub entries: Vec<(u32, Loc)>,
    pub extra_deps: Vec<(DepKey, u32)>,
}

/// Keyed monoidal inverted index over a tree set: union over trees, updated O(|changed trees|).
#[derive(Clone, Default)]
pub struct SetIndex {
    pub verified_at: u32,
    pub built_phase: u16,
    pub set_ver: u32,
    pub keyed: bool,
    pub has_extra: bool,
    pub per_tree: FxHashMap<u32, TreeSlice>,
    pub buckets: FxHashMap<u32, Vec<Loc>>,
    pub all: Vec<Loc>,
}

/// Cached subtree index for `reach(node, pat, key:)` shared across threads & phases.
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
        SubtreeShards(Arc::new(std::array::from_fn(|_| {
            RwLock::new(FxHashMap::default())
        })))
    }
}

/// Data Structure 2: Unified Stratified Keyed Z-Set Relation Store.
/// Each edge is stratified by its producing phase so Phase `p` only observes edges from phases `<= p`,
/// preventing later phases (e.g. `resolve`) from invalidating earlier phases (e.g. `link`).
#[derive(Clone, Default)]
pub struct Rel {
    pub rev: u32,
    versions: FxHashMap<DepKey, u32>,
    /// `(producer_phase, edge, multiplicity)`
    edges: Vec<(u16, Edge, u32)>,
    edge_ids: FxHashMap<(u16, Edge), u32>,
    /// Adjacency index: `(kind, slot, at) -> list of edge_ids` (all live edges across phases).
    adj: FxHashMap<(u16, u32, Loc), SmallVec<[u32; 2]>>,
    /// Which phases have ever produced edges of `kind` (typically 1-3 phases).
    kind_phases: FxHashMap<u16, SmallVec<[u16; 3]>>,
    /// Per-(phase, item) emitted edge IDs for Z-set diffing across laps AND incremental runs.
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
        if let DepKey::Index(id, key) = k {
            return self
                .index_versions
                .read()
                .expect("index_versions")
                .get(&(id, key))
                .copied()
                .unwrap_or(0);
        }
        self.versions.get(&k).copied().unwrap_or(0)
    }

    pub fn bump_indices(&self, id: u64, keys: &FxHashSet<u32>) {
        if keys.is_empty() {
            return;
        }
        let mut vers = self.index_versions.write().expect("index_versions");
        for &k in keys {
            *vers.entry((id, k)).or_default() += 1;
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

    pub fn bump_all_tags(&mut self, tree: u32) {
        let keys: Vec<DepKey> = self
            .versions
            .keys()
            .copied()
            .filter(|k| matches!(*k, DepKey::Tag(t, _) if t == tree))
            .collect();
        for k in keys {
            self.bump(k);
        }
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
        let id = self.edges.len() as u32;
        let kind = key.1.kind;
        let phases = self.kind_phases.entry(kind).or_default();
        if !phases.contains(&phase) {
            phases.push(phase);
            phases.sort_unstable();
            let notify: Vec<DepKey> = self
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

    /// Computes Z-set diff (`new` vs previous emission by `(phase, item)`), returning `(id, +1/-1)` changes.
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
        let mut delta = Vec::new();
        for &id in &new_ids {
            if !old_set.contains(&id) {
                delta.push((id, true));
            }
        }
        for &id in &old_ids {
            if !seen.contains(&id) {
                delta.push((id, false));
            }
        }
        delta
    }

    /// Retracts all edges emitted by `item` across all phases (on incremental file edit/removal).
    pub fn retract_item(&mut self, item: u32) {
        let keys: Vec<(u16, u32)> = self
            .owner_edges
            .keys()
            .copied()
            .filter(|&(_, f)| f == item)
            .collect();
        for k in keys {
            if let Some(ids) = self.owner_edges.remove(&k) {
                for id in ids {
                    self.apply_one(id, false);
                }
            }
        }
    }

    /// Commits a batch of Z-set deltas at the lap barrier; returns count of `0 <-> 1` flips.
    pub fn commit(&mut self, deltas: &[(u32, bool)]) -> usize {
        let mut flips = 0;
        for &(id, add) in deltas {
            if self.apply_one(id, add) {
                flips += 1;
            }
        }
        flips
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

    /// Producer phases `<= max_phase` that have emitted edges of `kind` (plus `max_phase` itself).
    pub fn visible_phases(&self, kind: u16, max_phase: u16) -> SmallVec<[u16; 4]> {
        let mut out = SmallVec::new();
        if let Some(ps) = self.kind_phases.get(&kind) {
            for &p in ps {
                if p <= max_phase {
                    out.push(p);
                }
            }
        }
        if !out.contains(&max_phase) {
            out.push(max_phase);
        }
        out
    }

    /// Deduplicated edges at `(kind, slot, at)` produced by phases `<= max_phase`.
    pub fn edges(&self, kind: u16, at: Loc, slot: usize, max_phase: u16) -> SmallVec<[&Edge; 4]> {
        let list = self
            .adj
            .get(&(kind, slot as u32, at))
            .map_or(&[][..], |v| &v[..]);
        let mut out: SmallVec<[&Edge; 4]> = SmallVec::new();
        for &id in list {
            let (p, edge, _) = &self.edges[id as usize];
            if *p <= max_phase && !out.contains(&edge) {
                out.push(edge);
            }
        }
        out
    }
}
