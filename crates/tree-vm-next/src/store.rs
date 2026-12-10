use std::hash::BuildHasher;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{Id, Layout, NONE, Pool, Segs, Table, cap_bytes, hash, map_bytes, vec_bytes};
use crate::ir::{Call, Elem, Env};
use crate::tree::Tree;
use crate::val::{Loc, TRUE, Val, intern, symbol_bytes};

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

pub enum Bucket<K> {
    All(Box<[Loc]>),
    Keyed(K),
}

pub struct Slice<K> {
    pub tree_ver: u32,
    pub deps: Box<[(DepKey, u32)]>,
    pub data: Bucket<K>,
}

impl<K> Slice<K> {
    #[inline]
    pub fn valid(&self, tree_ver: u32, mut ver: impl FnMut(DepKey) -> u32) -> bool {
        self.tree_ver == tree_ver && self.deps.iter().all(|&(k, v)| ver(k) == v)
    }
}

pub type SetSlice = Slice<Box<[u32]>>;
pub type SubtreeSlice = Slice<FxHashMap<u32, Box<[Loc]>>>;

#[derive(Clone)]
pub struct SetQuery {
    pub set_sym: u32,
    pub scope: usize,
    pub call: Call,
    pub elem: Arc<Elem>,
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
    pub per_tree: FxHashMap<u32, SetSlice>,
    pub buckets: FxHashMap<u32, Vec<Loc>>,
    pub all: Vec<Loc>,
}

const CACHE_SHARDS: usize = 64;
type SubtreeShard = RwLock<(
    FxHashMap<u64, Arc<SubtreeSlice>>,
    FxHashMap<u64, Arc<SubtreeSlice>>,
)>;

pub struct Indexes {
    pub sets: RwLock<FxHashMap<u64, Arc<RwLock<SetIndex>>>>,
    subtrees: Box<[SubtreeShard; CACHE_SHARDS]>,
}

impl Default for Indexes {
    fn default() -> Self {
        Self {
            sets: Default::default(),
            subtrees: Box::new(std::array::from_fn(|_| RwLock::default())),
        }
    }
}

impl Indexes {
    pub fn set(&self, id: u64, init: impl FnOnce() -> SetIndex) -> Arc<RwLock<SetIndex>> {
        if let Some(s) = self.sets.read().expect("set_indexes").get(&id) {
            return s.clone();
        }
        self.sets
            .write()
            .expect("set_indexes")
            .entry(id)
            .or_insert_with(|| Arc::new(RwLock::new(init())))
            .clone()
    }
    pub fn subtree_get(&self, k: u64) -> Option<Arc<SubtreeSlice>> {
        let g = self.subtrees[(FxBuildHasher.hash_one(k) as usize) & (CACHE_SHARDS - 1)]
            .read()
            .expect("cache");
        g.0.get(&k).or_else(|| g.1.get(&k)).cloned()
    }
    pub fn subtree_insert(&self, k: u64, v: Arc<SubtreeSlice>) {
        let mut g = self.subtrees[(FxBuildHasher.hash_one(k) as usize) & (CACHE_SHARDS - 1)]
            .write()
            .expect("cache");
        if g.0.len() >= 4_000 {
            g.1 = std::mem::take(&mut g.0);
        }
        g.0.insert(k, v);
    }
    pub fn bytes(&self) -> usize {
        let set_idx: usize = self
            .sets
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
                        .map(|s| {
                            vec_bytes(&s.deps)
                                + match &s.data {
                                    Bucket::All(a) => vec_bytes(a),
                                    Bucket::Keyed(k) => vec_bytes(k),
                                }
                        })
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
                            vec_bytes(&c.deps)
                                + match &c.data {
                                    Bucket::All(a) => vec_bytes(a),
                                    Bucket::Keyed(m) => {
                                        map_bytes(m)
                                            + m.values().map(|b| vec_bytes(b)).sum::<usize>()
                                    }
                                }
                        })
                        .sum::<usize>()
            })
            .sum();
        set_idx + sub
    }
}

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
    pub indexes: Indexes,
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
            indexes: Indexes::default(),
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
        (edges, adj, self.attrs.bytes(), self.indexes.bytes())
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
}

#[derive(Clone, Default)]
pub struct Config {
    pub reference: bool,
    pub observe: bool,
    pub drop_memos: bool,
    pub max_memos: usize,
    pub budget_ms: u64,
    pub max_edges: usize,
    pub abort: Option<Arc<AtomicBool>>,
}

pub type ItemDeps = FxHashMap<(usize, u32), Box<[(DepKey, u32)]>>;

#[derive(Default)]
pub struct State {
    pub items: Vec<Entry>,
    pub rel: Rel,
    pub crag: Crag,
    pub bits: Arc<[u32]>,
    pub item_deps: ItemDeps,
    pub item_out: FxHashMap<(usize, u32), Box<[u8]>>,
    pub cfg: Config,
}

impl State {
    pub fn aborted(&self) -> bool {
        self.cfg
            .abort
            .as_ref()
            .is_some_and(|a| a.load(Ordering::Relaxed))
    }

    pub fn set_members<'a>(
        &'a self,
        set: u32,
        sees: &'a [u32],
    ) -> impl Iterator<Item = (u32, u32, u32)> + 'a {
        self.items
            .iter()
            .enumerate()
            .filter(move |(_, f)| f.alive && f.set == set && sees.contains(&f.scope))
            .map(|(i, f)| (i as u32, f.tree.root, f.version))
    }

    fn bump_tree(&mut self, id: u32, set: u32) {
        self.rel.bump(DepKey::Source(id));
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
    }

    pub fn add_tree(&mut self, mut tree: Tree, set: u32, scope: u32) -> u32 {
        let id = self.items.len() as u32;
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, intern("root"), TRUE);
        self.items.push(Entry {
            tree,
            set,
            scope,
            base_scope: scope,
            version: 1,
            alive: true,
        });
        self.bump_tree(id, set);
        id
    }

    pub fn invalidate(&mut self, id: u32, set: u32) {
        for (p, owner) in self.rel.retract_tree(id) {
            self.item_deps.remove(&(p as usize, owner));
        }
        self.item_deps.retain(|&(_, f), _| f != id);
        self.item_out.retain(|&(_, f), _| f != id);
        self.bump_tree(id, set);
    }

    pub fn replace_tree(&mut self, id: u32, mut tree: Tree) {
        let set = self.items[id as usize].set;
        self.invalidate(id, set);
        let item = &mut self.items[id as usize];
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, intern("root"), TRUE);
        (item.tree, item.scope, item.version, item.alive) =
            (tree, item.base_scope, item.version + 1, true);
    }

    pub fn remove_tree(&mut self, id: u32) {
        let set = self.items[id as usize].set;
        self.invalidate(id, set);
        let item = &mut self.items[id as usize];
        (item.alive, item.version) = (false, item.version + 1);
    }

    pub fn bytes(&self) -> [(&'static str, usize); 11] {
        let (nodes, tags) = self.items.iter().fold((cap_bytes(&self.items), 0), |a, i| {
            let (n, t) = i.tree.bytes();
            (a.0 + n, a.1 + t)
        });
        let (edges, adj, attrs, indexes) = self.rel.bytes();
        let (memos, memo_pools) = self.crag.bytes();
        let item_deps = map_bytes(&self.item_deps)
            + self.item_deps.values().map(|d| vec_bytes(d)).sum::<usize>();
        let item_out =
            map_bytes(&self.item_out) + self.item_out.values().map(|b| vec_bytes(b)).sum::<usize>();
        [
            ("nodes", nodes),
            ("tags", tags),
            ("edges", edges),
            ("adj", adj),
            ("attrs", attrs),
            ("indexes", indexes),
            ("symbols", symbol_bytes()),
            ("memos", memos),
            ("memo_pools", memo_pools),
            ("item_deps", item_deps),
            ("item_out", item_out),
        ]
    }
}
