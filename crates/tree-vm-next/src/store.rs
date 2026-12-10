use std::hash::{BuildHasher, Hash, Hasher};
use std::mem::size_of;
use std::sync::{Arc, Mutex, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{Arena, HashIndex, Id, Layout, Pool, hash};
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
    Edge(u16, Loc, u16, u32),
    Set(u32),
    Index(u64, u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub kind: u16,
    pub from: Loc,
    pub to: Loc,
    pub attrs: Id,
}

#[derive(Clone, Default)]
pub struct Deps {
    pub keys: FxHashMap<DepKey, u32>,
    pub memos: FxHashSet<u32>,
}

impl Deps {
    pub fn record_key(&mut self, k: DepKey, ver: u32) {
        self.keys.entry(k).or_insert(ver);
    }
    pub fn record_memo(&mut self, id: u32) {
        self.memos.insert(id);
    }
    pub fn merge_from(&mut self, mut other: Deps) {
        for (k, v) in other.keys.drain() {
            self.keys.entry(k).or_insert(v);
        }
        self.memos.extend(other.memos.drain());
    }
}

#[derive(Clone, Copy)]
pub struct Memo {
    pub hash: u64,
    pub phase: u16,
    pub func: u32,
    pub key: Id,
    pub val: Id,
    pub edges: Id,
    pub out: Id,
    pub dep_keys: Id,
    pub dep_memos: Id,
}

impl Hash for Memo {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.hash.hash(h);
    }
}

const MEMO_SHARDS: usize = 256;
type MemoShard = RwLock<FxHashMap<u64, SmallVec<[Id; 1]>>>;

pub struct Crag {
    pub memos: Arena<Memo>,
    index: Box<[MemoShard; MEMO_SHARDS]>,
    pub vals: Pool<Val>,
    pub edges: Pool<Edge>,
    pub out: Pool<u8>,
    pub dep_keys: Pool<(DepKey, u32)>,
    pub dep_memos: Pool<u32>,
}

impl Default for Crag {
    fn default() -> Self {
        Self::new(Layout::default())
    }
}

impl Crag {
    pub fn new(l: Layout) -> Self {
        Self {
            memos: Arena::new(l),
            index: Box::new(std::array::from_fn(|_| RwLock::default())),
            vals: Pool::new(l),
            edges: Pool::new(l),
            out: Pool::new(l),
            dep_keys: Pool::new(l),
            dep_memos: Pool::new(l),
        }
    }
    pub fn len(&self) -> usize {
        self.memos.len()
    }
    pub fn is_empty(&self) -> bool {
        self.memos.is_empty()
    }
    pub fn clear(&mut self) {
        self.memos.clear();
        for s in self.index.iter_mut() {
            s.get_mut().expect("crag").clear();
        }
        self.vals.clear();
        self.edges.clear();
        self.out.clear();
        self.dep_keys.clear();
        self.dep_memos.clear();
    }
    pub fn find(&self, phase: u16, func: u32, key: &[Val]) -> SmallVec<[Id; 4]> {
        let h = hash(&(phase, func, key));
        let g = self.index[(h as usize) & (MEMO_SHARDS - 1)]
            .read()
            .expect("crag");
        let Some(bucket) = g.get(&h) else {
            return SmallVec::new();
        };
        bucket
            .iter()
            .rev()
            .copied()
            .filter(|&id| {
                let m = self.memos.get(id);
                m.hash == h && m.phase == phase && m.func == func && self.vals.get(m.key) == key
            })
            .collect()
    }
    #[allow(clippy::too_many_arguments)]
    pub fn push(
        &self,
        phase: u16,
        func: u32,
        key: &[Val],
        val: &[Val],
        wrote: &[Edge],
        out: &[u8],
        deps: &Deps,
    ) -> Id {
        let h = hash(&(phase, func, key));
        let dk: SmallVec<[(DepKey, u32); 8]> = deps.keys.iter().map(|(&k, &v)| (k, v)).collect();
        let dm: SmallVec<[u32; 8]> = deps.memos.iter().copied().collect();
        let id = self.memos.push(Memo {
            hash: h,
            phase,
            func,
            key: self.vals.push(key),
            val: self.vals.push(val),
            edges: self.edges.push(wrote),
            out: self.out.push(out),
            dep_keys: self.dep_keys.push(&dk),
            dep_memos: self.dep_memos.push(&dm),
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
        id
    }
    pub fn flatten_deps(&self, deps: &mut Deps) {
        let (mut stack, mut seen): (Vec<u32>, _) =
            (deps.memos.drain().collect(), FxHashSet::default());
        while let Some(id) = stack.pop() {
            if seen.insert(id) && self.memos.is_live(Id(id)) {
                let m = self.memos.get(Id(id));
                for &(k, v) in self.dep_keys.get(m.dep_keys) {
                    deps.keys.entry(k).or_insert(v);
                }
                stack.extend(self.dep_memos.get(m.dep_memos).iter().copied());
            }
        }
    }
    pub fn bytes(&self) -> (usize, usize) {
        let [m, _] = self.memos.bytes();
        let idx: usize = self
            .index
            .iter()
            .map(|s| map_bytes(&s.read().expect("crag")))
            .sum();
        let pools = self.vals.bytes()
            + self.edges.bytes()
            + self.out.bytes()
            + self.dep_keys.bytes()
            + self.dep_memos.bytes();
        (m + idx, pools)
    }
}

const CACHE_SHARDS: usize = 64;
struct GenShard<K, V> {
    hot: FxHashMap<K, Arc<V>>,
    cold: FxHashMap<K, Arc<V>>,
}
impl<K, V> Default for GenShard<K, V> {
    fn default() -> Self {
        Self {
            hot: Default::default(),
            cold: Default::default(),
        }
    }
}

pub struct Cache<K, V> {
    shards: Arc<[RwLock<GenShard<K, V>>; CACHE_SHARDS]>,
    cap: usize,
}
impl<K, V> Default for Cache<K, V> {
    fn default() -> Self {
        Self {
            shards: Arc::new(std::array::from_fn(|_| RwLock::default())),
            cap: 4_000,
        }
    }
}
impl<K: Eq + Hash, V> Cache<K, V> {
    fn shard(&self, k: &K) -> &RwLock<GenShard<K, V>> {
        &self.shards[(FxBuildHasher.hash_one(k) as usize) & (CACHE_SHARDS - 1)]
    }
    pub fn get(&self, k: &K) -> Option<Arc<V>> {
        let g = self.shard(k).read().expect("cache");
        g.hot.get(k).or_else(|| g.cold.get(k)).cloned()
    }
    pub fn insert(&self, k: K, v: Arc<V>) {
        let mut g = self.shard(&k).write().expect("cache");
        if g.hot.len() >= self.cap {
            g.cold = std::mem::take(&mut g.hot);
        }
        g.hot.insert(k, v);
    }
    pub fn bytes(&self, val_bytes: impl Fn(&V) -> usize) -> usize {
        self.shards
            .iter()
            .map(|s| {
                let g = s.read().expect("cache");
                map_bytes(&g.hot)
                    + map_bytes(&g.cold)
                    + g.hot
                        .values()
                        .chain(g.cold.values())
                        .map(|v| val_bytes(v))
                        .sum::<usize>()
            })
            .sum()
    }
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

#[derive(Clone, Copy)]
struct EdgeRec {
    phase: u16,
    kind: u16,
    from: Loc,
    to: Loc,
    attrs: Id,
    refs: u32,
}
impl Hash for EdgeRec {
    fn hash<H: Hasher>(&self, h: &mut H) {
        (self.phase, self.kind, self.from, self.to).hash(h);
    }
}

#[derive(Clone, Copy)]
struct Adj {
    kind: u16,
    slot: u32,
    at: Loc,
    edge: Id,
}
impl Hash for Adj {
    fn hash<H: Hasher>(&self, h: &mut H) {
        (self.kind, self.slot, self.at).hash(h);
    }
}

type EdgeVers = FxHashMap<(u16, u32, Loc), SmallVec<[(u16, u32); 2]>>;

pub struct Rel {
    pub rev: u32,
    versions: FxHashMap<DepKey, u32>,
    edge_vers: EdgeVers,
    edges: Arena<EdgeRec, HashIndex<EdgeRec>>,
    adj: Arena<Adj, HashIndex<Adj>>,
    pub attrs: Pool<Val>,
    owner_edges: FxHashMap<(u16, u32), Vec<Id>>,
    pub edge_trees: FxHashSet<u32>,
    pub set_indexes: Arc<RwLock<FxHashMap<u64, Arc<SetIndex>>>>,
    pub subtrees: Cache<u64, SubtreeCache>,
    index_locks: Arc<Mutex<FxHashMap<u64, Arc<Mutex<()>>>>>,
}

impl Default for Rel {
    fn default() -> Self {
        Self::new(Layout::default())
    }
}

impl Rel {
    pub fn new(l: Layout) -> Self {
        Self {
            rev: 0,
            versions: FxHashMap::default(),
            edge_vers: FxHashMap::default(),
            edges: Arena::new(l),
            adj: Arena::new(l),
            attrs: Pool::new(l),
            owner_edges: FxHashMap::default(),
            edge_trees: FxHashSet::default(),
            set_indexes: Default::default(),
            subtrees: Default::default(),
            index_locks: Default::default(),
        }
    }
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
    pub fn clear_ephemeral(&mut self) {
        self.edge_vers.clear();
        self.edge_vers.shrink_to_fit();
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
        self.edges.iter().filter(|(_, e)| e.refs > 0).count()
    }
    fn intern_edge(&mut self, phase: u16, e: Edge, src_attrs: &[Val]) -> Id {
        let key = (phase, e.kind, e.from, e.to);
        if let Some(id) = self
            .edges
            .find(&key, |r| {
                (r.phase, r.kind, r.from, r.to) == key && self.attrs.get(r.attrs) == src_attrs
            })
            .next()
        {
            return id;
        }
        let attrs = self.attrs.push(src_attrs);
        self.edges.push(EdgeRec {
            phase,
            kind: e.kind,
            from: e.from,
            to: e.to,
            attrs,
            refs: 0,
        })
    }
    pub fn diff_item(
        &mut self,
        phase: u16,
        item: u32,
        new_edges: &[Edge],
        src_vals: &Pool<Val>,
    ) -> Vec<(Id, bool)> {
        let mut seen = FxHashSet::default();
        let new_ids: Vec<Id> = new_edges
            .iter()
            .map(|&e| self.intern_edge(phase, e, src_vals.get(e.attrs)))
            .filter(|id| seen.insert(*id))
            .collect();
        let old_ids = self
            .owner_edges
            .insert((phase, item), new_ids.clone())
            .unwrap_or_default();
        let old_set: FxHashSet<Id> = old_ids.iter().copied().collect();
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
    pub fn commit(&mut self, deltas: &[(Id, bool)]) -> usize {
        deltas
            .iter()
            .filter(|&&(id, add)| self.apply_one(id, add))
            .count()
    }
    fn apply_one(&mut self, id: Id, add: bool) -> bool {
        let e = self.edges.get_mut(id);
        match add {
            true => e.refs += 1,
            false if e.refs > 0 => e.refs -= 1,
            false => return false,
        }
        if e.refs != add as u32 {
            return false;
        }
        let e = *e;
        let mut slots: SmallVec<[(Loc, u32); 4]> = smallvec::smallvec![(e.from, 0)];
        for (i, v) in self.attrs.get(e.attrs).iter().enumerate() {
            if let Some(l) = v.loc() {
                slots.push((l, i as u32 + 1));
            }
        }
        if add {
            self.edge_trees.extend([e.from.tree, e.to.tree]);
        }
        for (at, slot) in slots {
            if add {
                self.edge_trees.insert(at.tree);
            }
            if add {
                self.adj.push(Adj {
                    kind: e.kind,
                    slot,
                    at,
                    edge: id,
                });
            } else {
                let aid = self
                    .adj
                    .find(&(e.kind, slot, at), |a| {
                        (a.kind, a.slot, a.at) == (e.kind, slot, at) && a.edge == id
                    })
                    .next();
                if let Some(aid) = aid {
                    self.adj.remove(aid);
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
        let slot = slot as u32;
        let mut ids: SmallVec<[Id; 8]> = self
            .adj
            .find(&(kind, slot, at), |a| {
                (a.kind, a.slot, a.at) == (kind, slot, at)
            })
            .collect();
        ids.reverse();
        let mut out: SmallVec<[(Loc, &[Val]); 4]> = SmallVec::new();
        for aid in ids {
            let e = self.edges.get(self.adj.get(aid).edge);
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
        let [er, ei] = self.edges.bytes();
        let [ar, ai] = self.adj.bytes();
        let edges = er + ei + map_bytes(&self.owner_edges);
        let adj = ar + ai + map_bytes(&self.edge_vers) + map_bytes(&self.versions);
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
