use std::mem::{size_of, size_of_val};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{
    Id, Layout, NONE, Pool, Segs, Table, cap_bytes, hash, map_bytes, map_spill_bytes,
};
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

pub struct Memo {
    pub meta: u32,
    pub cost: u32,
    pub rev: u32,
    pub prio: AtomicU32,
    pub key: Id,
    pub val: Id,
    pub edges: Id,
    pub out: Id,
    pub dep_keys: Id,
    pub dep_memos: Id,
}

#[inline]
fn meta(phase: u16, func: u32) -> u32 {
    ((phase as u32) << 17) | ((func & 0x8000_0000) >> 15) | (func & 0xFFFF)
}

#[inline]
fn fbit(mt: u32) -> (usize, u64) {
    let b = (mt.wrapping_mul(0x9E37_79B9) >> 22) as usize;
    (b >> 6, 1u64 << (b & 63))
}

const MEMO_SHARDS: usize = 256;
const CACHE_SHARDS: usize = 64;
type MemoShard = RwLock<FxHashMap<u64, SmallVec<[Id; 1]>>>;
type SubShard = RwLock<(FxHashMap<u64, Arc<SubSlice>>, FxHashMap<u64, Arc<SubSlice>>)>;

pub struct Crag {
    pub memos: Segs<Memo>,
    clock: AtomicU32,
    index: Box<[MemoShard; MEMO_SHARDS]>,
    has_func: [AtomicU64; 16],
    stats: Box<[(AtomicU32, AtomicU32); 512]>,
    pub vals: Pool<Val>,
    pub edges: Pool<Edge>,
    pub out: Pool<u8>,
    pub dep_keys: Pool<(DepKey, u32)>,
    pub dep_memos: Pool<u32>,
}

impl Default for Crag {
    fn default() -> Self {
        const {
            assert!(
                size_of::<DepKey>() == 16
                    && size_of::<Memo>() == 40
                    && size_of::<EdgeRec>() == 24
                    && size_of::<Adj>() == 16
            );
        }
        let l = Layout::default();
        Self {
            memos: Segs::new(l),
            clock: AtomicU32::new(0),
            index: Box::new(std::array::from_fn(|_| RwLock::default())),
            has_func: std::array::from_fn(|_| AtomicU64::new(0)),
            stats: Box::new(std::array::from_fn(|_| {
                (AtomicU32::new(0), AtomicU32::new(0))
            })),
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
    #[inline]
    fn stat_slot(func: u32) -> usize {
        (func.wrapping_mul(0x9E37_79B9) as usize) & 511
    }
    #[inline]
    pub fn memoize(&self, func: u32) -> bool {
        let (h, m) = &self.stats[Self::stat_slot(func)];
        let misses = m.load(Ordering::Relaxed);
        misses < 8192 || h.load(Ordering::Relaxed).saturating_mul(2000) >= misses
    }
    #[inline]
    pub fn note(&self, func: u32, hit: bool) {
        let (h, m) = &self.stats[Self::stat_slot(func)];
        if hit {
            h.fetch_add(1, Ordering::Relaxed);
        } else {
            m.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn find(&self, h: u64, phase: u16, func: u32, key: &[Val]) -> SmallVec<[Id; 2]> {
        let mt = meta(phase, func);
        let (w, m) = fbit(mt);
        if self.has_func[w].load(Ordering::Relaxed) & m == 0 {
            return SmallVec::new();
        }
        let g = self.index[(h as usize) & (MEMO_SHARDS - 1)]
            .read()
            .expect("crag");
        g.get(&h)
            .into_iter()
            .flatten()
            .rev()
            .copied()
            .filter(|&id| {
                let x = self.memos.get(id);
                x.meta == mt && self.vals.get(x.key) == key
            })
            .collect()
    }
    pub fn touch(&self, id: Id) {
        let m = self.memos.get(id);
        let p = self.clock.load(Ordering::Relaxed).saturating_add(m.cost) | 0x8000_0000;
        if m.prio.load(Ordering::Relaxed) != p {
            m.prio.store(p, Ordering::Relaxed);
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn push(
        &self,
        h: u64,
        phase: u16,
        func: u32,
        cost: u32,
        rev: u32,
        prio: Option<u32>,
        key: &[Val],
        val: &[Val],
        wrote: &[Edge],
        out: &[u8],
        dk: &[(DepKey, u32)],
        dm: &[u32],
    ) -> Id {
        let mt = if prio.is_some() {
            func
        } else {
            meta(phase, func)
        };
        let p = prio.unwrap_or_else(|| {
            self.clock.load(Ordering::Relaxed).saturating_add(cost) & 0x7FFF_FFFF
        });
        let id = self.memos.push(Memo {
            meta: mt,
            cost,
            rev,
            prio: AtomicU32::new(p),
            key: self.vals.push(key),
            val: self.vals.push(val),
            edges: self.edges.push(wrote),
            out: self.out.push(out),
            dep_keys: self.dep_keys.push(dk),
            dep_memos: self.dep_memos.push(dm),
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
        let (w, m) = fbit(mt);
        if self.has_func[w].load(Ordering::Relaxed) & m == 0 {
            self.has_func[w].fetch_or(m, Ordering::Relaxed);
        }
        id
    }
    pub fn evict(&mut self, target: usize) {
        let memos = &self.memos;
        let mut all: Vec<(u32, u64, Id)> = self
            .index
            .iter_mut()
            .flat_map(|sh| sh.get_mut().expect("crag").iter())
            .flat_map(|(&h, list)| {
                list.iter().filter_map(move |&id| {
                    let p = memos.get(id).prio.load(Ordering::Relaxed);
                    (p >= 0x8000_0000).then_some((p, h, id))
                })
            })
            .collect();
        let next = Self::default();
        for (dst, src) in next.stats.iter().zip(self.stats.iter()) {
            dst.0
                .store(src.0.load(Ordering::Relaxed) >> 1, Ordering::Relaxed);
            dst.1
                .store(src.1.load(Ordering::Relaxed) >> 1, Ordering::Relaxed);
        }
        let start = if all.len() > target {
            let cut = all.len() - target;
            next.clock.store(
                all.select_nth_unstable_by_key(cut, |x| x.0).1.0 & 0x7FFF_FFFF,
                Ordering::Relaxed,
            );
            cut
        } else {
            0
        };
        for &(prio, h, id) in &all[start..] {
            let m = self.memos.get(id);
            let (raw_dk, raw_dm) = (
                self.dep_keys.get(m.dep_keys),
                self.dep_memos.get(m.dep_memos),
            );
            let flat: Vec<_>;
            let dk = if raw_dm.is_empty() {
                raw_dk
            } else if raw_dm.len() <= 8 {
                flat = self.flatten_deps(raw_dk, raw_dm).into_iter().collect();
                if flat.len() > 64 {
                    continue;
                }
                &flat
            } else {
                continue;
            };
            next.push(
                h,
                0,
                m.meta,
                m.cost,
                m.rev,
                Some(prio & 0x7FFF_FFFF),
                self.vals.get(m.key),
                self.vals.get(m.val),
                self.edges.get(m.edges),
                self.out.get(m.out),
                dk,
                &[],
            );
        }
        *self = next;
    }
    pub fn flatten_deps(
        &self,
        raw_keys: &[(DepKey, u32)],
        raw_memos: &[u32],
    ) -> FxHashMap<DepKey, u32> {
        let mut keys = FxHashMap::default();
        raw_keys.iter().for_each(|&(k, v)| {
            keys.entry(k).or_insert(v);
        });
        let (mut stack, mut seen) = (raw_memos.to_vec(), FxHashSet::default());
        while let Some(id) = stack.pop() {
            if seen.insert(id) {
                let m = self.memos.get(Id(id));
                self.dep_keys.get(m.dep_keys).iter().for_each(|&(k, v)| {
                    keys.entry(k).or_insert(v);
                });
                stack.extend(self.dep_memos.get(m.dep_memos));
            }
        }
        keys
    }
    pub fn bytes(&self) -> (usize, usize) {
        let idx: usize = self
            .index
            .iter()
            .map(|s| map_spill_bytes(&s.read().expect("crag")))
            .sum();
        let pools = self.vals.bytes()
            + self.edges.bytes()
            + self.out.bytes()
            + self.dep_keys.bytes()
            + self.dep_memos.bytes();
        (self.memos.bytes() + idx, pools)
    }
}

pub struct SetSlice {
    pub ver: u32,
    pub keys: Box<[u32]>,
    pub deps: Box<[(DepKey, u32)]>,
}

pub struct SubSlice {
    pub ver: u32,
    pub buckets: FxHashMap<u32, Box<[Loc]>>,
    pub deps: Box<[(DepKey, u32)]>,
}

pub struct SetIndex {
    pub set_sym: u32,
    pub scope: usize,
    pub call: Call,
    pub elem: Arc<Elem>,
    pub env: Env,
    pub verified_at: u32,
    pub built_phase: u16,
    pub set_ver: u32,
    pub keyed: bool,
    pub has_extra: bool,
    pub per_tree: FxHashMap<u32, SetSlice>,
    pub buckets: FxHashMap<u32, Vec<Loc>>,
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
    pub live_edges: usize,
    adj: Table<Adj>,
    pub attrs: Pool<Val>,
    owner_edges: FxHashMap<(u16, u32), Vec<u32>>,
    pub edge_trees: FxHashSet<u32>,
    pub set_indexes: RwLock<FxHashMap<u64, Arc<RwLock<SetIndex>>>>,
    subtrees: Box<[SubShard; CACHE_SHARDS]>,
}

impl Default for Rel {
    fn default() -> Self {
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
                let (mp, kind, slot) = ((p >> 16) as u8, (p >> 8) as u8, p as u8);
                self.edge_vers.get(&(kind, slot, at)).map_or(0, |v| {
                    v.iter()
                        .filter(|x| x.0 <= mp)
                        .fold(0u32, |a, x| a.wrapping_add(x.1))
                })
            }
            DepKey::Tag(t, _) => self
                .versions
                .get(&DepKey::Tree(t))
                .copied()
                .unwrap_or(0)
                .wrapping_add(self.versions.get(&k).copied().unwrap_or(0)),
            _ => self.versions.get(&k).copied().unwrap_or(0),
        }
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
    pub fn sub_get(&self, k: u64) -> Option<Arc<SubSlice>> {
        let g = self.subtrees[(hash(&k) as usize) & (CACHE_SHARDS - 1)]
            .read()
            .expect("cache");
        g.0.get(&k).or_else(|| g.1.get(&k)).cloned()
    }
    pub fn sub_put(&self, k: u64, v: Arc<SubSlice>) {
        let mut g = self.subtrees[(hash(&k) as usize) & (CACHE_SHARDS - 1)]
            .write()
            .expect("cache");
        if g.0.len() >= 4_000 {
            g.1 = std::mem::take(&mut g.0);
        }
        g.0.insert(k, v);
    }

    fn intern_edge(&mut self, phase: u16, e: Edge, src: &[Val]) -> u32 {
        let key = (phase as u8, e.kind as u8, e.from, e.to);
        let h = hash(&key);
        if let Some(id) = self
            .edges
            .find(h, |r| {
                (r.phase, r.kind, r.from, r.to) == key && self.attrs.get(r.attrs) == src
            })
            .next()
        {
            return id;
        }
        let rec = EdgeRec {
            phase: phase as u8,
            kind: e.kind as u8,
            refs: 0,
            from: e.from,
            to: e.to,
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
        let mut owners = std::mem::take(&mut self.owner_edges);
        owners.retain(|&k, ids| {
            let mut hit = false;
            ids.retain(|&id| {
                let e = *self.edges.get(id);
                let drop = k.1 == tree
                    || e.from.tree == tree
                    || e.to.tree == tree
                    || self
                        .attrs
                        .get(e.attrs)
                        .iter()
                        .any(|v| v.loc().is_some_and(|l| l.tree == tree));
                if drop {
                    self.apply_one(id, false);
                    hit = true;
                }
                !drop
            });
            if hit && k.1 != tree {
                inv.push(k);
            }
            !ids.is_empty()
        });
        self.owner_edges = owners;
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
        if !add && e.refs == 0 {
            return false;
        }
        e.refs = if add {
            e.refs.saturating_add(1)
        } else {
            e.refs - 1
        };
        if e.refs != add as u16 {
            return false;
        }
        self.live_edges = self
            .live_edges
            .wrapping_add(if add { 1 } else { usize::MAX });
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
            let h = hash(&(e.kind, slot, at));
            if add {
                self.edge_trees.insert(at.tree);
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
        let (k, s, mp) = (kind as u8, slot as u8, max_p as u8);
        let mut ids: SmallVec<[u32; 8]> = self
            .adj
            .find(hash(&(k, s, at)), |a| (a.kind, a.slot, a.at) == (k, s, at))
            .collect();
        ids.reverse();
        let mut out: SmallVec<[(Loc, &[Val]); 4]> = SmallVec::new();
        for aid in ids {
            let e = *self.edges.get(self.adj.get(aid).edge);
            if e.phase <= mp {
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
            + map_spill_bytes(&self.edge_vers)
            + map_bytes(&self.versions)
            + self.edge_trees.capacity() * 5;
        let mut idx: usize = self
            .set_indexes
            .read()
            .expect("set_indexes")
            .values()
            .map(|slot| {
                let i = slot.read().expect("set_index");
                map_bytes(&i.buckets)
                    + map_bytes(&i.per_tree)
                    + i.buckets.values().map(cap_bytes).sum::<usize>()
                    + i.per_tree
                        .values()
                        .map(|s| size_of_val(&*s.keys) + size_of_val(&*s.deps))
                        .sum::<usize>()
            })
            .sum();
        for sh in self.subtrees.iter() {
            let g = sh.read().expect("cache");
            idx += map_bytes(&g.0) + map_bytes(&g.1);
            for c in g.0.values().chain(g.1.values()) {
                idx += size_of_val(&*c.deps)
                    + map_bytes(&c.buckets)
                    + c.buckets.values().map(|b| size_of_val(&**b)).sum::<usize>();
            }
        }
        (edges, adj, self.attrs.bytes(), idx)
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
    fn prep_tree(&self, mut tree: Tree) -> Tree {
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, intern("root"), TRUE);
        tree
    }
    pub fn add_tree(&mut self, tree: Tree, set: u32, scope: u32) -> u32 {
        let (id, tree) = (self.items.len() as u32, self.prep_tree(tree));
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
    pub fn replace_tree(&mut self, id: u32, tree: Tree) {
        self.invalidate(id, self.items[id as usize].set);
        let tree = self.prep_tree(tree);
        let item = &mut self.items[id as usize];
        (item.tree, item.scope, item.version, item.alive) =
            (tree, item.base_scope, item.version + 1, true);
    }
    pub fn remove_tree(&mut self, id: u32) {
        self.invalidate(id, self.items[id as usize].set);
        let item = &mut self.items[id as usize];
        (item.alive, item.version) = (false, item.version + 1);
    }
    pub fn bytes(&self) -> [(&'static str, usize); 11] {
        let (nodes, tags) = self.items.iter().fold((cap_bytes(&self.items), 0), |a, i| {
            let (n, t) = i.tree.bytes();
            (a.0 + n, a.1 + t)
        });
        let ((edges, adj, attrs, indexes), (memos, memo_pools)) =
            (self.rel.bytes(), self.crag.bytes());
        let deps = map_bytes(&self.item_deps)
            + self
                .item_deps
                .values()
                .map(|d| size_of_val(&**d))
                .sum::<usize>();
        let out = map_bytes(&self.item_out)
            + self
                .item_out
                .values()
                .map(|b| size_of_val(&**b))
                .sum::<usize>();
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
            ("item_deps", deps),
            ("item_out", out),
        ]
    }
}
