use std::hash::BuildHasher;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{Id, Layout, NONE, Pool, Segs, Table, hash};
use crate::term::{Call, Elem, Env};
use crate::val::{Loc, Val};

pub fn vec_bytes<T>(v: &[T]) -> usize {
    std::mem::size_of_val(v)
}
pub fn cap_bytes<T>(v: &Vec<T>) -> usize {
    v.capacity() * size_of::<T>()
}
pub fn map_bytes<K, V>(m: &FxHashMap<K, V>) -> usize {
    m.capacity() * (size_of::<K>() + size_of::<V>() + 1)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DepKey {
    Source(u32),
    Tree(u32),
    Tag(u32, u32),
    Edge(Loc, u32),
    Set(u32),
    Index(u32, u32, u32),
}

impl DepKey {
    #[inline]
    pub fn edge(phase: u16, at: Loc, kind: u16, slot: u32) -> Self {
        Self::Edge(at, ((phase as u32) << 16) | ((kind as u32) << 8) | slot)
    }
    #[inline]
    pub fn index(id: u64, key: u32) -> Self {
        Self::Index(id as u32, (id >> 32) as u32, key)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: Id,
}

#[derive(Clone, Copy)]
pub struct Memo {
    pub meta: u32,
    pub key: Id,
    pub val: Id,
    pub edges: Id,
    pub out: Id,
    pub dep_keys: Id,
    pub dep_memos: Id,
}

#[inline]
fn memo_meta(phase: u16, func: u32) -> u32 {
    ((phase as u32) << 17) | ((func & 0x8000_0000) >> 15) | (func & 0xFFFF)
}

const MEMO_SHARDS: usize = 256;
type MemoShard = RwLock<FxHashMap<u64, SmallVec<[Id; 1]>>>;

pub struct Crag {
    pub memos: Segs<Memo>,
    index: Box<[MemoShard; MEMO_SHARDS]>,
    has_func: [AtomicU64; 16],
    pub vals: Pool<Val>,
    pub edges: Pool<Edge>,
    pub out: Pool<u8>,
    pub dep_keys: Pool<(DepKey, u32)>,
    pub dep_memos: Pool<u32>,
}

impl Default for Crag {
    fn default() -> Self {
        const {
            assert!(size_of::<DepKey>() == 16);
            assert!(size_of::<Memo>() == 28);
            assert!(size_of::<EdgeRec>() == 24);
            assert!(size_of::<Adj>() == 16);
        }
        let l = Layout::default();
        Self {
            memos: Segs::new(l),
            index: Box::new(std::array::from_fn(|_| RwLock::default())),
            has_func: std::array::from_fn(|_| AtomicU64::new(0)),
            vals: Pool::new(l),
            edges: Pool::new(l),
            out: Pool::new(l),
            dep_keys: Pool::new(l),
            dep_memos: Pool::new(l),
        }
    }
}

impl Crag {
    pub fn len(&self) -> usize {
        self.memos.len()
    }
    pub fn is_empty(&self) -> bool {
        self.memos.is_empty()
    }
    pub fn reset(&mut self) {
        *self = Self::default();
    }
    pub fn find(&self, h: u64, phase: u16, func: u32, key: &[Val]) -> SmallVec<[Id; 4]> {
        let bit = ((phase as usize) * 37 + (func as usize)) & 1023;
        if self.has_func[bit >> 6].load(Ordering::Relaxed) & (1u64 << (bit & 63)) == 0 {
            return SmallVec::new();
        }
        let meta = memo_meta(phase, func);
        let g = self.index[(h as usize) & (MEMO_SHARDS - 1)]
            .read()
            .expect("crag");
        g.get(&h)
            .into_iter()
            .flatten()
            .rev()
            .copied()
            .filter(|&id| {
                let m = self.memos.get(id);
                m.meta == meta && self.vals.get(m.key) == key
            })
            .collect()
    }
    #[allow(clippy::too_many_arguments)]
    pub fn push(
        &self,
        h: u64,
        phase: u16,
        func: u32,
        key: &[Val],
        val: &[Val],
        wrote: &[Edge],
        out: &[u8],
        dep_keys: &[(DepKey, u32)],
        dep_memos: &[u32],
    ) -> Id {
        let id = self.memos.push(Memo {
            meta: memo_meta(phase, func),
            key: self.vals.push(key),
            val: self.vals.push(val),
            edges: self.edges.push(wrote),
            out: self.out.push(out),
            dep_keys: self.dep_keys.push(dep_keys),
            dep_memos: self.dep_memos.push(dep_memos),
        });
        let mut g = self.index[(h as usize) & (MEMO_SHARDS - 1)]
            .write()
            .expect("crag");
        let list = g.entry(h).or_default();
        if list.len() < 4 {
            list.push(id);
        } else {
            list[0] = id;
        }
        let bit = ((phase as usize) * 37 + (func as usize)) & 1023;
        let mask = 1u64 << (bit & 63);
        if self.has_func[bit >> 6].load(Ordering::Relaxed) & mask == 0 {
            self.has_func[bit >> 6].fetch_or(mask, Ordering::Relaxed);
        }
        id
    }
    pub fn flatten_deps(
        &self,
        raw_keys: &[(DepKey, u32)],
        raw_memos: &[u32],
    ) -> FxHashMap<DepKey, u32> {
        let mut keys = FxHashMap::default();
        for &(k, v) in raw_keys {
            keys.entry(k).or_insert(v);
        }
        let (mut stack, mut seen): (Vec<u32>, _) = (raw_memos.to_vec(), FxHashSet::default());
        while let Some(id) = stack.pop() {
            if seen.insert(id) {
                let m = self.memos.get(Id(id));
                for &(k, v) in self.dep_keys.get(m.dep_keys) {
                    keys.entry(k).or_insert(v);
                }
                stack.extend(self.dep_memos.get(m.dep_memos).iter().copied());
            }
        }
        keys
    }
    pub fn bytes(&self) -> (usize, usize) {
        let idx: usize = self
            .index
            .iter()
            .map(|s| {
                let g = s.read().expect("crag");
                map_bytes(&g)
                    + g.values()
                        .filter(|v| v.spilled())
                        .map(|v| v.capacity() * size_of::<Id>())
                        .sum::<usize>()
            })
            .sum();
        let pools = self.vals.bytes()
            + self.edges.bytes()
            + self.out.bytes()
            + self.dep_keys.bytes()
            + self.dep_memos.bytes();
        (self.memos.bytes() + idx, pools)
    }
}

#[derive(Default)]
pub struct TreeSlice {
    pub tree_ver: u32,
    pub all: Box<[Loc]>,
    pub keys: Box<[u32]>,
    pub extra_deps: Box<[(DepKey, u32)]>,
}

#[derive(Clone)]
pub struct SetQuery {
    pub set_sym: u32,
    pub scope: usize,
    pub call: Call,
    pub elem: Elem,
    pub env: Env,
}

pub struct SetIndex {
    pub query: SetQuery,
    pub verified_at: u32,
    pub built_phase: u16,
    pub set_ver: u32,
    pub keyed: bool,
    pub has_extra: bool,
    pub built: bool,
    pub per_tree: FxHashMap<u32, TreeSlice>,
    pub buckets: FxHashMap<u32, Vec<Loc>>,
    pub all: Vec<Loc>,
}

pub struct SubtreeCache {
    pub tree_ver: u32,
    pub all: Box<[Loc]>,
    pub buckets: FxHashMap<u32, Box<[Loc]>>,
    pub dep_keys: Box<[(DepKey, u32)]>,
}

const CACHE_SHARDS: usize = 64;
type SubtreeShard = RwLock<(
    FxHashMap<u64, Arc<SubtreeCache>>,
    FxHashMap<u64, Arc<SubtreeCache>>,
)>;

#[derive(Clone, Copy)]
struct EdgeRec {
    phase: u8,
    kind: u8,
    refs: u16,
    from: Loc,
    to: Loc,
    attrs: Id,
}

#[derive(Clone, Copy)]
struct Adj {
    kind: u8,
    slot: u8,
    at: Loc,
    edge: u32,
}

type EdgeVers = FxHashMap<(u8, u8, Loc), SmallVec<[(u8, u32); 2]>>;

pub struct Rel {
    pub rev: u32,
    versions: FxHashMap<DepKey, u32>,
    edge_vers: EdgeVers,
    edges: Table<EdgeRec>,
    live_edges: usize,
    adj: Table<Adj>,
    pub attrs: Pool<Val>,
    owner_edges: FxHashMap<(u16, u32), Vec<u32>>,
    pub edge_trees: FxHashSet<u32>,
    pub set_indexes: RwLock<FxHashMap<u64, Arc<RwLock<SetIndex>>>>,
    subtrees: Box<[SubtreeShard; CACHE_SHARDS]>,
}

impl Default for Rel {
    fn default() -> Self {
        Self {
            rev: 0,
            versions: FxHashMap::default(),
            edge_vers: FxHashMap::default(),
            edges: Table::default(),
            live_edges: 0,
            adj: Table::default(),
            attrs: Pool::new(Layout::single()),
            owner_edges: FxHashMap::default(),
            edge_trees: FxHashSet::default(),
            set_indexes: Default::default(),
            subtrees: Box::new(std::array::from_fn(|_| RwLock::default())),
        }
    }
}

impl Rel {
    #[inline]
    pub fn version(&self, k: DepKey) -> u32 {
        match k {
            DepKey::Edge(at, p) => {
                let (max_p, kind, slot) = ((p >> 16) as u8, (p >> 8) as u8, p as u8);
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
    pub fn clear_ephemeral(&mut self) {
        self.edge_vers.clear();
        self.edge_vers.shrink_to_fit();
    }
    pub fn subtree_get(&self, k: u64) -> Option<Arc<SubtreeCache>> {
        let g = self.subtrees[(FxBuildHasher.hash_one(k) as usize) & (CACHE_SHARDS - 1)]
            .read()
            .expect("cache");
        g.0.get(&k).or_else(|| g.1.get(&k)).cloned()
    }
    pub fn subtree_insert(&self, k: u64, v: Arc<SubtreeCache>) {
        let mut g = self.subtrees[(FxBuildHasher.hash_one(k) as usize) & (CACHE_SHARDS - 1)]
            .write()
            .expect("cache");
        if g.0.len() >= 4_000 {
            g.1 = std::mem::take(&mut g.0);
        }
        g.0.insert(k, v);
    }
    pub fn set_index(&self, id: u64, init: impl FnOnce() -> SetIndex) -> Arc<RwLock<SetIndex>> {
        if let Some(s) = self.set_indexes.read().expect("set_indexes").get(&id) {
            return s.clone();
        }
        self.set_indexes
            .write()
            .expect("set_indexes")
            .entry(id)
            .or_insert_with(|| Arc::new(RwLock::new(init())))
            .clone()
    }
    pub fn has_edge_refs(&self, tree: u32) -> bool {
        self.edge_trees.contains(&tree)
    }
    pub fn edge_count(&self) -> usize {
        self.live_edges
    }
    fn intern_edge(&mut self, phase: u16, e: Edge, src_attrs: &[Val]) -> u32 {
        let key = (phase as u8, e.kind as u8, e.from, e.to);
        let h = hash(&key);
        if let Some(id) = self
            .edges
            .find(h, |r| {
                (r.phase, r.kind, r.from, r.to) == key && self.attrs.get(r.attrs) == src_attrs
            })
            .next()
        {
            return id;
        }
        let attrs = self.attrs.push(src_attrs);
        self.edges.push(
            EdgeRec {
                phase: phase as u8,
                kind: e.kind as u8,
                refs: 0,
                from: e.from,
                to: e.to,
                attrs,
            },
            h,
            |r| hash(&(r.phase, r.kind, r.from, r.to)),
            |_| true,
        )
    }
    pub fn diff_item(
        &mut self,
        phase: u16,
        item: u32,
        new_edges: &[Edge],
        src_vals: &Pool<Val>,
    ) -> Vec<(u32, bool)> {
        let mut seen = FxHashSet::default();
        let new_ids: Vec<u32> = new_edges
            .iter()
            .map(|&e| self.intern_edge(phase, e, src_vals.get(e.attrs)))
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
                let e = *self.edges.get(id);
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
        let e = self.edges.get_mut(id);
        match add {
            true => e.refs = e.refs.saturating_add(1),
            false if e.refs > 0 => e.refs -= 1,
            false => return false,
        }
        if e.refs != add as u16 {
            return false;
        }
        self.live_edges = if add {
            self.live_edges + 1
        } else {
            self.live_edges - 1
        };
        let e = *e;
        let mut slots: SmallVec<[(Loc, u8); 4]> = smallvec::smallvec![(e.from, 0)];
        for (i, v) in self.attrs.get(e.attrs).iter().enumerate() {
            if let Some(l) = v.loc() {
                slots.push((l, i as u8 + 1));
            }
        }
        if add {
            self.edge_trees.extend([e.from.tree, e.to.tree]);
        }
        for (at, slot) in slots {
            if add {
                self.edge_trees.insert(at.tree);
            }
            let h = hash(&(e.kind, slot, at));
            if add {
                self.adj.push(
                    Adj {
                        kind: e.kind,
                        slot,
                        at,
                        edge: id,
                    },
                    h,
                    |a| hash(&(a.kind, a.slot, a.at)),
                    |a| a.edge != NONE,
                );
            } else {
                let aid = self
                    .adj
                    .find(h, |a| {
                        (a.kind, a.slot, a.at) == (e.kind, slot, at) && a.edge == id
                    })
                    .next();
                if let Some(aid) = aid {
                    self.adj.get_mut(aid).edge = NONE;
                    self.adj.remove(aid, h);
                }
            }
            let ev = self.edge_vers.entry((e.kind, slot, at)).or_default();
            match ev.iter_mut().find(|x| x.0 == e.phase) {
                Some(entry) => entry.1 += 1,
                None => ev.push((e.phase, 1)),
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
        let (kind, slot, max_p) = (kind as u8, slot as u8, max_p as u8);
        let mut ids: SmallVec<[u32; 8]> = self
            .adj
            .find(hash(&(kind, slot, at)), |a| {
                (a.kind, a.slot, a.at) == (kind, slot, at)
            })
            .collect();
        ids.reverse();
        let mut out: SmallVec<[(Loc, &[Val]); 4]> = SmallVec::new();
        for aid in ids {
            let e = *self.edges.get(self.adj.get(aid).edge);
            if e.phase <= max_p {
                let row = (e.to, self.attrs.get(e.attrs));
                if !out.contains(&row) {
                    out.push(row);
                }
            }
        }
        out
    }
    pub fn bytes(&self) -> (usize, usize, usize, usize) {
        let edges = self.edges.bytes()
            + map_bytes(&self.owner_edges)
            + self.owner_edges.values().map(cap_bytes).sum::<usize>();
        let adj = self.adj.bytes()
            + map_bytes(&self.edge_vers)
            + self
                .edge_vers
                .values()
                .filter(|v| v.spilled())
                .map(|v| v.capacity() * size_of::<(u8, u32)>())
                .sum::<usize>()
            + map_bytes(&self.versions)
            + self.edge_trees.capacity() * (size_of::<u32>() + 1);
        let set_idx: usize = self
            .set_indexes
            .read()
            .expect("set_indexes")
            .values()
            .map(|slot| {
                let idx = slot.read().expect("set_index");
                cap_bytes(&idx.all)
                    + map_bytes(&idx.buckets)
                    + idx.buckets.values().map(cap_bytes).sum::<usize>()
                    + map_bytes(&idx.per_tree)
                    + idx
                        .per_tree
                        .values()
                        .map(|s| vec_bytes(&s.all) + vec_bytes(&s.keys) + vec_bytes(&s.extra_deps))
                        .sum::<usize>()
            })
            .sum();
        let sub: usize = self
            .subtrees
            .iter()
            .map(|s| {
                let g = s.read().expect("cache");
                map_bytes(&g.0)
                    + map_bytes(&g.1)
                    + g.0
                        .values()
                        .chain(g.1.values())
                        .map(|c| {
                            vec_bytes(&c.all)
                                + map_bytes(&c.buckets)
                                + c.buckets.values().map(|b| vec_bytes(b)).sum::<usize>()
                                + vec_bytes(&c.dep_keys)
                        })
                        .sum::<usize>()
            })
            .sum();
        (edges, adj, self.attrs.bytes(), set_idx + sub)
    }
}
