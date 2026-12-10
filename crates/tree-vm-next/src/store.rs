use std::hash::{BuildHasher, Hash};
use std::mem::size_of;
use std::sync::{Arc, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{Id, Layout, NONE, Pool, Segs, hash};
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

const MEMO_SHARDS: usize = 256;
type MemoShard = RwLock<FxHashMap<u64, SmallVec<[Id; 1]>>>;

pub struct Crag {
    pub memos: Segs<Memo>,
    index: Box<[MemoShard; MEMO_SHARDS]>,
    pub vals: Pool<Val>,
    pub edges: Pool<Edge>,
    pub out: Pool<u8>,
    pub dep_keys: Pool<(DepKey, u32)>,
    pub dep_memos: Pool<u32>,
}

impl Default for Crag {
    fn default() -> Self {
        let l = Layout::default();
        Self {
            memos: Segs::new(l),
            index: Box::new(std::array::from_fn(|_| RwLock::default())),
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
    pub fn find(&self, phase: u16, func: u32, key: &[Val]) -> SmallVec<[Id; 4]> {
        let h = hash(&(phase, func, key));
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
            if seen.insert(id) {
                let m = self.memos.get(Id(id));
                for &(k, v) in self.dep_keys.get(m.dep_keys) {
                    deps.keys.entry(k).or_insert(v);
                }
                stack.extend(self.dep_memos.get(m.dep_memos).iter().copied());
            }
        }
    }
    pub fn bytes(&self) -> (usize, usize) {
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
        (self.memos.bytes() + idx, pools)
    }
}

struct Table<T> {
    vals: Vec<T>,
    next: Vec<u32>,
    heads: Vec<u32>,
    live: usize,
}

impl<T> Default for Table<T> {
    fn default() -> Self {
        Self {
            vals: Vec::new(),
            next: Vec::new(),
            heads: Vec::new(),
            live: 0,
        }
    }
}

impl<T> Table<T> {
    fn rehash(&mut self, key_hash: impl Fn(&T) -> u64, alive: impl Fn(&T) -> bool) {
        let cap = (self.heads.len() * 2).max(64);
        self.heads.clear();
        self.heads.resize(cap, NONE);
        let mask = cap - 1;
        for (i, v) in self.vals.iter().enumerate() {
            if alive(v) {
                let b = (key_hash(v) as usize) & mask;
                self.next[i] = self.heads[b];
                self.heads[b] = i as u32;
            }
        }
    }
    fn push(
        &mut self,
        v: T,
        h: u64,
        key_hash: impl Fn(&T) -> u64,
        alive: impl Fn(&T) -> bool,
    ) -> u32 {
        if self.live >= self.heads.len() * 2 {
            self.rehash(key_hash, alive);
        }
        let id = self.vals.len() as u32;
        let b = (h as usize) & (self.heads.len() - 1);
        self.vals.push(v);
        self.next.push(self.heads[b]);
        self.heads[b] = id;
        self.live += 1;
        id
    }
    fn remove(&mut self, id: u32, h: u64) {
        if self.heads.is_empty() {
            return;
        }
        let b = (h as usize) & (self.heads.len() - 1);
        let (mut prev, mut cur) = (NONE, self.heads[b]);
        while cur != NONE {
            let nxt = self.next[cur as usize];
            if cur == id {
                if prev == NONE {
                    self.heads[b] = nxt;
                } else {
                    self.next[prev as usize] = nxt;
                }
                self.live -= 1;
                return;
            }
            (prev, cur) = (cur, nxt);
        }
    }
    fn find<'a>(
        &'a self,
        h: u64,
        same: impl Fn(&T) -> bool + 'a,
    ) -> impl Iterator<Item = u32> + 'a {
        let start = if self.heads.is_empty() {
            NONE
        } else {
            self.heads[(h as usize) & (self.heads.len() - 1)]
        };
        std::iter::successors((start != NONE).then_some(start), move |&id| {
            let n = self.next[id as usize];
            (n != NONE).then_some(n)
        })
        .filter(move |&id| same(&self.vals[id as usize]))
    }
    fn bytes(&self) -> usize {
        cap_bytes(&self.vals) + cap_bytes(&self.next) + cap_bytes(&self.heads)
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

pub struct Cache<K, V>(Arc<[RwLock<GenShard<K, V>>; CACHE_SHARDS]>);
impl<K, V> Default for Cache<K, V> {
    fn default() -> Self {
        Self(Arc::new(std::array::from_fn(|_| RwLock::default())))
    }
}
impl<K: Eq + Hash, V> Cache<K, V> {
    fn shard(&self, k: &K) -> &RwLock<GenShard<K, V>> {
        &self.0[(FxBuildHasher.hash_one(k) as usize) & (CACHE_SHARDS - 1)]
    }
    pub fn get(&self, k: &K) -> Option<Arc<V>> {
        let g = self.shard(k).read().expect("cache");
        g.hot.get(k).or_else(|| g.cold.get(k)).cloned()
    }
    pub fn insert(&self, k: K, v: Arc<V>) {
        let mut g = self.shard(&k).write().expect("cache");
        if g.hot.len() >= 4_000 {
            g.cold = std::mem::take(&mut g.hot);
        }
        g.hot.insert(k, v);
    }
    pub fn bytes(&self, val_bytes: impl Fn(&V) -> usize) -> usize {
        self.0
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

impl SetIndex {
    pub fn new(query: SetQuery, keyed: bool) -> Self {
        Self {
            query,
            verified_at: 0,
            built_phase: 0,
            set_ver: 0,
            keyed,
            has_extra: false,
            built: false,
            per_tree: FxHashMap::default(),
            buckets: FxHashMap::default(),
            all: Vec::new(),
        }
    }
}

#[derive(Clone)]
pub struct SubtreeCache {
    pub tree_ver: u32,
    pub all: Box<[Loc]>,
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

#[derive(Clone, Copy)]
struct Adj {
    kind: u16,
    slot: u32,
    at: Loc,
    edge: u32,
}

type EdgeVers = FxHashMap<(u16, u32, Loc), SmallVec<[(u16, u32); 2]>>;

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
    pub subtrees: Cache<u64, SubtreeCache>,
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
            attrs: Pool::new(Layout::default()),
            owner_edges: FxHashMap::default(),
            edge_trees: FxHashSet::default(),
            set_indexes: Default::default(),
            subtrees: Default::default(),
        }
    }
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
    pub fn clear_ephemeral(&mut self) {
        self.edge_vers.clear();
        self.edge_vers.shrink_to_fit();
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
        let key = (phase, e.kind, e.from, e.to);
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
                phase,
                kind: e.kind,
                from: e.from,
                to: e.to,
                attrs,
                refs: 0,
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
                let e = self.edges.vals[id as usize];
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
        let e = &mut self.edges.vals[id as usize];
        match add {
            true => e.refs += 1,
            false if e.refs > 0 => e.refs -= 1,
            false => return false,
        }
        if e.refs != add as u32 {
            return false;
        }
        if add {
            self.live_edges += 1;
        } else {
            self.live_edges -= 1;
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
                    self.adj.vals[aid as usize].edge = NONE;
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
        let slot = slot as u32;
        let mut ids: SmallVec<[u32; 8]> = self
            .adj
            .find(hash(&(kind, slot, at)), |a| {
                (a.kind, a.slot, a.at) == (kind, slot, at)
            })
            .collect();
        ids.reverse();
        let mut out: SmallVec<[(Loc, &[Val]); 4]> = SmallVec::new();
        for aid in ids {
            let e = self.edges.vals[self.adj.vals[aid as usize].edge as usize];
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
        let edges = self.edges.bytes() + map_bytes(&self.owner_edges);
        let adj = self.adj.bytes() + map_bytes(&self.edge_vers) + map_bytes(&self.versions);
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
