use std::sync::{Arc, Mutex, RwLock};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{Pool, ShardedCache, Span, cap_bytes, map_bytes, vec_bytes};
use crate::term::{Call, Elem, Env};
use crate::val::{Loc, Val};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DepKey {
    Source(u32),
    Tree(u32),
    Tag(u32, u32),
    Edge(u16, Loc, u16, u32),
    Set(u32),
    Index(u64, u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: Span,
}

#[derive(Clone, Default)]
pub struct TreeSlice {
    pub tree_ver: u32,
    pub all: Vec<Loc>,
    pub keys: Vec<u32>,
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

type EdgeVers = FxHashMap<(u16, u32, Loc), SmallVec<[(u16, u32); 2]>>;

#[derive(Clone, Default)]
pub struct Rel {
    pub rev: u32,
    versions: FxHashMap<DepKey, u32>,
    edge_vers: EdgeVers,
    edges: Vec<(u16, Edge, u32)>,
    pub attrs: Pool<Val>,
    edge_ids: FxHashMap<(u16, u16, Loc, Loc), SmallVec<[u32; 2]>>,
    adj: FxHashMap<(u16, u32, Loc), SmallVec<[u32; 2]>>,
    owner_edges: FxHashMap<(u16, u32), Vec<u32>>,
    pub edge_trees: FxHashSet<u32>,
    pub set_indexes: Arc<RwLock<FxHashMap<u64, Arc<SetIndex>>>>,
    pub subtrees: ShardedCache<u64, SubtreeCache>,
    index_locks: Arc<Mutex<FxHashMap<u64, Arc<Mutex<()>>>>>,
}

impl Rel {
    #[inline]
    pub fn version(&self, k: DepKey) -> u32 {
        match k {
            DepKey::Edge(max_p, at, kind, slot) => {
                self.edge_vers.get(&(kind, slot, at)).map_or(0, |v| {
                    v.iter()
                        .filter(|x| x.0 <= max_p)
                        .fold(0u32, |a, x| a.wrapping_add(x.1))
                })
            }
            DepKey::Tag(t, _) => self.ver(DepKey::Tree(t)).wrapping_add(self.ver(k)),
            _ => self.ver(k),
        }
    }

    #[inline]
    fn ver(&self, k: DepKey) -> u32 {
        self.versions.get(&k).copied().unwrap_or(0)
    }

    #[inline]
    pub fn bump(&mut self, k: DepKey) {
        *self.versions.entry(k).or_default() += 1;
        self.rev += 1;
    }

    pub fn index_lock(&self, id: u64) -> Arc<Mutex<()>> {
        self.index_locks
            .lock()
            .expect("index_locks")
            .entry(id)
            .or_default()
            .clone()
    }

    pub fn has_edge_refs(&self, tree: u32) -> bool {
        self.edge_trees.contains(&tree)
    }
    pub fn edge_count(&self) -> usize {
        self.edges.iter().filter(|(_, _, r)| *r > 0).count()
    }

    fn intern_edge(&mut self, phase: u16, e: Edge, src_attrs: &[Val]) -> u32 {
        let bucket = self
            .edge_ids
            .entry((phase, e.kind, e.from, e.to))
            .or_default();
        if let Some(&id) = bucket
            .iter()
            .find(|&&id| self.attrs.get(self.edges[id as usize].1.attrs) == src_attrs)
        {
            return id;
        }
        let id = self.edges.len() as u32;
        let attrs = self.attrs.push(src_attrs);
        self.edges.push((phase, Edge { attrs, ..e }, 0));
        bucket.push(id);
        id
    }

    pub fn diff_item(
        &mut self,
        phase: u16,
        item: u32,
        new_edges: &[Edge],
        src_attrs: &Pool<Val>,
    ) -> Vec<(u32, bool)> {
        let mut seen = FxHashSet::default();
        let new_ids: Vec<u32> = new_edges
            .iter()
            .map(|&e| self.intern_edge(phase, e, src_attrs.get(e.attrs)))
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
        let mut inv = Vec::new();
        for k in self.owner_edges.keys().copied().collect::<Vec<_>>() {
            let ids = self.owner_edges.remove(&k).unwrap_or_default();
            if k.1 == tree {
                ids.into_iter().for_each(|id| {
                    self.apply_one(id, false);
                });
                continue;
            }
            let (mut kept, mut hit) = (Vec::with_capacity(ids.len()), false);
            for id in ids {
                let e = self.edges[id as usize].1;
                let touches = e.from.tree == tree
                    || e.to.tree == tree
                    || self
                        .attrs
                        .get(e.attrs)
                        .iter()
                        .any(|v| v.loc().is_some_and(|l| l.tree == tree));
                if touches {
                    self.apply_one(id, false);
                    hit = true;
                } else {
                    kept.push(id);
                }
            }
            if !kept.is_empty() {
                self.owner_edges.insert(k, kept);
            }
            if hit {
                inv.push(k);
            }
        }
        inv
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
        let (phase, edge) = (*phase, *edge);
        let mut slots: SmallVec<[(Loc, u32); 4]> = smallvec::smallvec![(edge.from, 0)];
        for (i, v) in self.attrs.get(edge.attrs).iter().enumerate() {
            if let Some(l) = v.loc() {
                slots.push((l, i as u32 + 1));
            }
        }
        if add {
            self.edge_trees.extend([edge.from.tree, edge.to.tree]);
        }
        for (at, slot) in slots {
            if add {
                self.edge_trees.insert(at.tree);
            }
            let list = self.adj.entry((edge.kind, slot, at)).or_default();
            if add {
                list.push(id);
            } else {
                list.retain(|x| *x != id);
            }
            let ev = self.edge_vers.entry((edge.kind, slot, at)).or_default();
            match ev.iter_mut().find(|x| x.0 == phase) {
                Some(e) => e.1 += 1,
                None => ev.push((phase, 1)),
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
        max_p: u16,
    ) -> SmallVec<[(Loc, &[Val]); 4]> {
        let mut out: SmallVec<[(Loc, &[Val]); 4]> = SmallVec::new();
        for &id in self.adj.get(&(kind, slot as u32, at)).into_iter().flatten() {
            let (p, edge, _) = self.edges[id as usize];
            if p <= max_p {
                let row = (edge.to, self.attrs.get(edge.attrs));
                if !out.contains(&row) {
                    out.push(row);
                }
            }
        }
        out
    }

    pub fn bytes(&self) -> (usize, usize, usize, usize) {
        let edges =
            cap_bytes(&self.edges) + map_bytes(&self.edge_ids) + map_bytes(&self.owner_edges);
        let adj = map_bytes(&self.adj) + map_bytes(&self.edge_vers) + map_bytes(&self.versions);
        let set_idx: usize = self
            .set_indexes
            .read()
            .expect("set_indexes")
            .values()
            .map(|idx| {
                cap_bytes(&idx.all)
                    + map_bytes(&idx.buckets)
                    + idx.buckets.values().map(cap_bytes).sum::<usize>()
                    + map_bytes(&idx.per_tree)
            })
            .sum();
        let sub = self.subtrees.bytes(|c| {
            vec_bytes(&c.all)
                + map_bytes(&c.buckets)
                + c.buckets.values().map(|b| vec_bytes(b)).sum::<usize>()
                + vec_bytes(&c.dep_keys)
        });
        (edges, adj, self.attrs.bytes(), set_idx + sub)
    }
}
