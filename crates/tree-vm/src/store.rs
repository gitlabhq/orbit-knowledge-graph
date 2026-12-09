use std::hash::BuildHasher;

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};

use crate::base::{Loc, TRUE, Val, Vals, intern};
use crate::tree::{Node, Tree};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Block {
    Tree(u32),
    Edge(u32, u16, u32),
    Set(u32),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub other: Loc,
    pub attrs: Box<[Val]>,
}

#[derive(Clone)]
pub struct File {
    pub tree: Tree,
    pub version: u32,
    pub set: u32,
    pub scope: u32,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Key(pub u32, pub Box<[Val]>);

#[derive(Clone, Default)]
pub struct Deps {
    pub reads: FxHashMap<Block, u32>,
    pub rows: FxHashSet<u32>,
}

#[derive(Clone)]
pub struct Row {
    f: u32,
    args: Box<[Val]>,
    pub vals: Box<[Val]>,
    pub reads: Box<[(Block, u32)]>,
    pub rows: Box<[u32]>,
    pub extra: Option<Box<Extra>>,
    pub local: bool,
    pub kept: bool,
    epoch: u32,
    prio: u32,
    bytes: u32,
    cost: u32,
    item: u32,
}

#[derive(Clone, Default)]
pub struct Extra {
    pub effects: Box<[crate::eval::Effect]>,
}

#[derive(Clone, Default)]
pub struct Cache {
    pub rows: Vec<Option<Box<Row>>>,
    index: hashbrown::HashTable<u32>,
    free: Vec<u32>,
    pub made: Vec<u32>,
    pub item: u32,
    drained: Option<u32>,
    pub file: u32,
    clock: u32,
    bytes: u64,
    pub evicted: u64,
    pub budget: u64,
    pub epoch: u32,
}

impl Cache {
    pub fn get(&mut self, f: u32, args: &[Val]) -> Option<u32> {
        let (rows, hash) = (&self.rows, FxBuildHasher.hash_one((f, args)));
        let same = |&i: &u32| {
            rows[i as usize]
                .as_ref()
                .is_some_and(|r| r.f == f && *r.args == *args)
        };
        let id = *self.index.find(hash, same)?;
        let r = self.rows[id as usize].as_mut().expect("indexed row");
        r.prio = self.clock.saturating_add(r.cost);
        Some(id)
    }
    pub fn insert(
        &mut self,
        key: Key,
        vals: Vals,
        deps: &mut Deps,
        extra: Option<Box<Extra>>,
        cost: u64,
    ) -> u32 {
        if let Some(old) = self.get(key.0, &key.1) {
            self.remove(old);
        }
        let more = extra
            .as_ref()
            .map_or(0, |x| size_of::<Extra>() + x.effects.len() * 48);
        let n = key.1.len() + vals.len();
        let bytes = size_of::<Row>() + 24 + n * 16 + deps.reads.len() * 16 + deps.rows.len() * 4;
        let bytes = (bytes + more) as u32;
        if self.held() + bytes as u64 > self.budget && self.drained != Some(self.item) {
            let rows = self
                .index
                .iter()
                .filter_map(|&id| Some((self.rows[id as usize].as_ref()?, id)));
            let mut victims: Vec<_> = (rows
                .filter(|(r, _)| r.item != self.item)
                .map(|(r, id)| (r.prio, id)))
            .collect();
            victims.sort_unstable();
            for (prio, id) in victims {
                if self.held() + bytes as u64 <= self.budget / 8 * 7 {
                    break;
                }
                self.clock = prio;
                self.remove(id);
                self.evicted += 1;
            }
            if self.held() + bytes as u64 > self.budget {
                self.drained = Some(self.item);
            }
        }
        let (id, hash, prio) = (
            self.free.pop().unwrap_or(self.rows.len() as u32),
            FxBuildHasher.hash_one((key.0, &*key.1)),
            self.clock.saturating_add(cost as u32),
        );
        self.bytes += bytes as u64;
        let (reads, rows): (Box<[_]>, Box<[u32]>) =
            (deps.reads.drain().collect(), deps.rows.drain().collect());
        let (epoch, cost, vals) = (self.epoch, cost as u32, vals.into_iter().collect());
        let own = |b: &Block| matches!(*b, Block::Tree(t) | Block::Edge(t, ..) if t == self.file);
        let local = reads.iter().all(|(b, _)| own(b))
            && (rows.iter()).all(|&d| {
                (self.rows[d as usize].as_ref()).is_some_and(|r| r.local && r.item == self.item)
            });
        let mut todo: Vec<u32> = if local { Vec::new() } else { rows.to_vec() };
        while let Some(d) = todo.pop() {
            if let Some(r) = self.rows[d as usize].as_mut().filter(|r| !r.kept) {
                r.kept = true;
                todo.extend(&r.rows);
            }
        }
        let row = Row {
            f: key.0,
            args: key.1,
            vals,
            reads,
            rows,
            extra,
            local,
            kept: false,
            epoch,
            prio,
            bytes,
            cost,
            item: self.item,
        };
        if id as usize == self.rows.len() {
            self.rows.push(None);
        }
        self.rows[id as usize] = Some(Box::new(row));
        self.made.push(id);
        let rows = &self.rows;
        (self.index).insert_unique(hash, id, |&i| {
            let r = rows[i as usize].as_ref().expect("row");
            FxBuildHasher.hash_one((r.f, &*r.args))
        });
        id
    }
    pub fn remove(&mut self, id: u32) {
        if let Some(r) = self.rows.get_mut(id as usize).and_then(Option::take) {
            let hash = FxBuildHasher.hash_one((r.f, &*r.args));
            if let Ok(e) = self.index.find_entry(hash, |&x| x == id) {
                e.remove();
            }
            self.bytes -= r.bytes as u64;
        }
    }
    pub fn release(&mut self, id: u32) {
        self.remove(id);
        self.free.push(id);
    }
    pub fn held(&self) -> u64 {
        let ids = self.index.capacity() + self.free.capacity() + self.made.capacity();
        self.bytes + (self.rows.capacity() * 8 + ids * 4) as u64
    }
    pub fn clear(&mut self) {
        let budget = self.budget;
        *self = Cache {
            budget,
            ..Default::default()
        };
    }
}

#[derive(Default)]
pub struct Store {
    pub files: Vec<File>,
    pub cache: Cache,
    pub sets: FxHashMap<u32, u32>,
    edges: Vec<EdgeRec>,
    find: hashbrown::HashTable<u32>,
    index: FxHashMap<(u16, u32, Loc), smallvec::SmallVec<[u32; 2]>>,
    versions: FxHashMap<Block, u32>,
    pub bits: std::sync::Arc<[u32]>,
    states: FxHashMap<std::any::TypeId, Box<dyn std::any::Any + Send + Sync>>,
}

impl Store {
    pub fn add(&mut self, mut tree: Tree, set: u32, scope: u32) -> u32 {
        let root = tree.root;
        tree.bits = self.bits.clone();
        tree.set_tag(root, intern("root"), TRUE);
        self.files.push(File {
            tree,
            version: 0,
            set,
            scope,
        });
        self.files.len() as u32 - 1
    }
    pub fn node(&self, at: Loc) -> Node<'_> {
        Node {
            tree: &self.files[at.tree as usize].tree,
            id: at.node,
            ti: at.tree,
        }
    }
    pub fn version(&self, b: Block) -> u32 {
        match b {
            Block::Tree(f) => self.files[f as usize].version,
            Block::Edge(..) => self.versions.get(&b).copied().unwrap_or(0),
            Block::Set(s) => self.sets.get(&s).copied().unwrap_or(0),
        }
    }
    pub fn get(&mut self, key: &Key) -> Option<u32> {
        (self.cache.get(key.0, &key.1)).filter(|&id| self.valid(id))
    }
    pub fn valid(&mut self, id: u32) -> bool {
        let Some(r) = self.cache.rows.get(id as usize).and_then(|r| r.as_deref()) else {
            return false;
        };
        let ok = r.epoch == self.cache.epoch
            || r.reads.iter().all(|(b, v)| self.version(*b) == *v)
                && (0..r.rows.len()).all(|i| {
                    let d = self.cache.rows[id as usize].as_deref().expect("row").rows[i];
                    stacker::maybe_grow(1 << 16, 1 << 22, || self.valid(d))
                });
        if ok {
            self.cache.rows[id as usize].as_mut().expect("row").epoch = self.cache.epoch;
        }
        ok
    }
    pub fn bytes(&self) -> [u64; 4] {
        let e =
            self.edges.len() * size_of::<EdgeRec>() + self.index.len() * 40 + self.find.len() * 4;
        let tree = |t: &Tree| t.nodes.len() * size_of::<crate::tree::N>() + t.tags.len() * 40;
        let t: usize = self.files.iter().map(|f| tree(&f.tree)).sum();
        [self.cache.held(), e as u64, t as u64, self.cache.evicted]
    }
    pub fn reset(&mut self) {
        self.cache.clear();
        self.sets = Default::default();
        self.versions.clear();
        for file in &mut self.files {
            file.version = 0;
        }
    }
    pub fn state<T: Default + Send + Sync + 'static>(&mut self) -> &mut T {
        let slot = self.states.entry(std::any::TypeId::of::<T>());
        let any = slot.or_insert_with(|| Box::new(T::default()));
        any.downcast_mut().expect("state type")
    }
    pub fn tree_mut(&mut self, f: u32) -> &mut Tree {
        let file = &mut self.files[f as usize];
        file.version += 1;
        self.cache.epoch += 1;
        *self.sets.entry(file.set).or_default() += 1;
        &mut file.tree
    }
    pub fn intern(&mut self, kind: u16, from: Loc, e: &Edge) -> u32 {
        let (edges, hash) = (&self.edges, FxBuildHasher.hash_one((kind, from, e)));
        let same = |&i: &u32| {
            (
                edges[i as usize].kind,
                edges[i as usize].from,
                &edges[i as usize].edge,
            ) == (kind, from, e)
        };
        if let Some(&id) = self.find.find(hash, same) {
            return id;
        }
        let id = self.edges.len() as u32;
        self.edges.push(EdgeRec {
            kind,
            from,
            edge: e.clone(),
            refs: 0,
        });
        let edges = &self.edges;
        let hasher = |&i: &u32| {
            let r = &edges[i as usize];
            FxBuildHasher.hash_one((r.kind, r.from, &r.edge))
        };
        self.find.insert_unique(hash, id, hasher);
        id
    }
    pub fn hold(&mut self, id: u32, add: bool) {
        let r = &mut self.edges[id as usize];
        match add {
            true => r.refs += 1,
            false if r.refs > 0 => r.refs -= 1,
            false => return,
        }
        if r.refs != add as u32 {
            return;
        }
        let (kind, attrs) = (r.kind, r.edge.attrs.iter().enumerate());
        let slots = [(r.from, 0)]
            .into_iter()
            .chain(attrs.filter_map(|(i, v)| Some((v.loc()?, i + 1))));
        for (at, slot) in slots.collect::<Vec<_>>() {
            let list = self.index.entry((kind, slot as u32, at)).or_default();
            if add {
                list.push(id)
            } else {
                list.retain(|i| *i != id)
            }
            *self
                .versions
                .entry(Block::Edge(at.tree, kind, slot as u32))
                .or_default() += 1;
            self.cache.epoch += 1;
        }
    }
    pub fn edges(&self, kind: u16, at: Loc, slot: usize) -> impl Iterator<Item = &Edge> {
        let list = self
            .index
            .get(&(kind, slot as u32, at))
            .map_or(&[][..], |v| &v[..]);
        list.iter().map(|&i| &self.edges[i as usize].edge)
    }
}

#[derive(Clone)]
struct EdgeRec {
    kind: u16,
    from: Loc,
    edge: Edge,
    refs: u32,
}
