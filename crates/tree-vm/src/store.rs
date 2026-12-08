use std::collections::BTreeSet;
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

#[derive(Clone, Default)]
pub struct Adjacency {
    pub version: u32,
    pub out: FxHashMap<u32, Vec<Edge>>,
}

#[derive(Clone)]
pub struct File {
    pub tree: Tree,
    pub version: u32,
    pub edges: std::collections::BTreeMap<(u16, usize), Adjacency>,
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
    pub key: Key,
    pub vals: Box<[Val]>,
    pub reads: Box<[(Block, u32)]>,
    pub rows: Box<[u32]>,
    pub extra: Option<Box<Extra>>,
    epoch: u64,
    prio: u64,
    bytes: u64,
    cost: u64,
}

#[derive(Clone, Default)]
pub struct Extra {
    pub wrote: Box<[(u16, Loc, Edge)]>,
    pub out: Box<[u8]>,
    pub map: FxHashMap<u32, Vec<Loc>>,
    pub regex: Option<std::sync::Arc<regex::Regex>>,
}

#[derive(Clone, Default)]
pub struct Cache {
    pub rows: FxHashMap<u32, Box<Row>>,
    index: hashbrown::HashTable<u32>,
    order: BTreeSet<(u64, u32)>,
    pins: Vec<u32>,
    pub next: u32,
    clock: u64,
    bytes: u64,
    pub budget: u64,
    pub epoch: u64,
}

impl Cache {
    pub fn get(&mut self, key: &Key) -> Option<u32> {
        let rows = &self.rows;
        let id = *self
            .index
            .find(FxBuildHasher.hash_one(key), |i| rows[i].key == *key)?;
        let r = self.rows.get_mut(&id).expect("indexed row");
        if self.order.remove(&(r.prio, id)) {
            r.prio = self.clock + r.cost;
            self.order.insert((r.prio, id));
        }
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
        if let Some(old) = self.get(&key) {
            self.remove(old);
        }
        let more = extra.as_ref().map_or(0, |x| {
            size_of::<Extra>()
                + x.wrote.len() * 48
                + x.out.len()
                + x.map.len() * 48
                + x.regex.as_ref().map_or(0, |r| r.as_str().len() * 256)
        });
        let n = key.1.len() + vals.len();
        let bytes =
            (size_of::<Row>() + 96 + n * 16 + deps.reads.len() * 16 + deps.rows.len() * 4 + more)
                as u64;
        while self.bytes + bytes > self.budget
            && let Some(&(prio, id)) = self.order.first()
        {
            self.clock = prio;
            self.remove(id);
        }
        let (id, hash, prio) = (self.next, FxBuildHasher.hash_one(&key), self.clock + cost);
        self.next += 1;
        self.bytes += bytes;
        self.order.insert((prio, id));
        self.rows.insert(
            id,
            Box::new(Row {
                key,
                vals: vals.into_iter().collect(),
                reads: deps.reads.drain().collect(),
                rows: deps.rows.drain().collect(),
                extra,
                epoch: self.epoch,
                prio,
                bytes,
                cost,
            }),
        );
        let rows = &self.rows;
        self.index
            .insert_unique(hash, id, |i| FxBuildHasher.hash_one(&rows[i].key));
        id
    }
    pub fn remove(&mut self, id: u32) {
        if let Some(r) = self.rows.remove(&id) {
            self.order.remove(&(r.prio, id));
            if let Ok(e) = self
                .index
                .find_entry(FxBuildHasher.hash_one(&r.key), |&x| x == id)
            {
                e.remove();
            }
            self.bytes -= r.bytes;
        }
    }
    pub fn pin(&mut self, id: u32) {
        if let Some(r) = self.rows.get(&id)
            && self.order.remove(&(r.prio, id))
        {
            self.pins.push(id);
        }
    }
    pub fn unpin(&mut self) {
        for id in std::mem::take(&mut self.pins) {
            if let Some(r) = self.rows.get(&id) {
                self.order.insert((r.prio, id));
            }
        }
    }
    pub fn clear(&mut self) {
        let (budget, epoch) = (self.budget, self.epoch);
        *self = Cache {
            budget,
            epoch,
            ..Default::default()
        };
    }
}

#[derive(Clone, Default)]
pub struct Store {
    pub files: Vec<File>,
    pub cache: Cache,
    pub sets: FxHashMap<u32, u32>,
    pub owners: FxHashMap<(u16, Loc, Edge), u32>,
    pub bits: std::sync::Arc<[u32]>,
}

impl Store {
    pub fn add(&mut self, mut tree: Tree, set: u32, scope: u32) -> u32 {
        let root = tree.root;
        tree.bits = self.bits.clone();
        tree.set_tag(root, intern("root"), TRUE);
        self.files.push(File {
            tree,
            version: 0,
            edges: Default::default(),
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
            Block::Edge(f, k, d) => {
                (self.files[f as usize].edges.get(&(k, d as usize))).map_or(0, |a| a.version)
            }
            Block::Set(s) => self.sets.get(&s).copied().unwrap_or(0),
        }
    }
    pub fn valid(&mut self, id: u32) -> bool {
        let Some(r) = self.cache.rows.get(&id) else {
            return false;
        };
        let ok = r.epoch == self.cache.epoch
            || r.reads.iter().all(|(b, v)| self.version(*b) == *v)
                && (0..r.rows.len()).all(|i| {
                    let d = self.cache.rows[&id].rows[i];
                    stacker::maybe_grow(1 << 16, 1 << 22, || self.valid(d))
                });
        if ok {
            self.cache.rows.get_mut(&id).expect("row").epoch = self.cache.epoch;
        }
        ok
    }
    pub fn reset(&mut self) {
        self.cache.clear();
        self.sets = Default::default();
        for file in &mut self.files {
            file.version = 0;
            file.edges.values_mut().for_each(|a| a.version = 0);
        }
    }
    pub fn tree_mut(&mut self, f: u32) -> &mut Tree {
        let file = &mut self.files[f as usize];
        file.version += 1;
        self.cache.epoch += 1;
        *self.sets.entry(file.set).or_default() += 1;
        &mut file.tree
    }
    pub fn link(&mut self, kind: u16, from: Loc, e: Edge, add: bool) {
        let mut at = vec![(from, 0)];
        at.extend(
            e.attrs
                .iter()
                .enumerate()
                .filter_map(|(i, v)| Some((v.loc()?, i + 1))),
        );
        for (l, slot) in at {
            let edges = &mut self.files[l.tree as usize].edges;
            let a = edges.entry((kind, slot)).or_default();
            let list = a.out.entry(l.node).or_default();
            match (add, if slot == 0 { !add } else { list.contains(&e) }) {
                (true, false) => list.push(e.clone()),
                (false, true) => list.retain(|x| *x != e),
                _ => continue,
            }
            a.version += 1;
            self.cache.epoch += 1;
        }
    }
    pub fn edges(&self, kind: u16, at: Loc, slot: usize) -> &[Edge] {
        let a = self.files[at.tree as usize].edges.get(&(kind, slot));
        a.and_then(|a| a.out.get(&at.node))
            .map_or(&[], Vec::as_slice)
    }
}
