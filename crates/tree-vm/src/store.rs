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
    pub memo: FxHashMap<(usize, u32, u32), u32>,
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
    pub checked: u64,
}

#[derive(Clone, Default)]
pub struct Extra {
    pub wrote: Box<[(u16, Loc, Edge)]>,
    pub out: Box<[u8]>,
    pub map: FxHashMap<u32, Vec<Loc>>,
}

#[derive(Clone, Default)]
pub struct Store {
    pub files: Vec<File>,
    pub derived: hashbrown::HashTable<u32>,
    pub rows: Vec<Option<Box<Row>>>,
    pub epoch: u64,
    pub sets: FxHashMap<u32, u32>,
    pub owners: FxHashMap<(u16, Loc, Edge), u32>,
    pub regexes: FxHashMap<&'static str, std::sync::Arc<regex::Regex>>,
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
            memo: FxHashMap::default(),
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
    pub fn row(&mut self, key: &Key) -> Option<u32> {
        let rows = &self.rows;
        let same = |&i: &u32| rows[i as usize].as_ref().is_some_and(|r| r.key == *key);
        let id = *self.derived.find(FxBuildHasher.hash_one(key), same)?;
        self.valid(id).then_some(id)
    }
    pub fn release(&mut self, from: usize, f: u32, seen: &mut Deps) {
        let mut local = FxHashSet::default();
        for id in from as u32..self.rows.len() as u32 {
            let own = |b: &Block| matches!(*b, Block::Tree(t) | Block::Edge(t, ..) if t == f);
            if self.valid(id)
                && let Some(r) = &self.rows[id as usize]
                && r.reads.iter().all(|(b, _)| own(b))
                && r.rows.iter().all(|d| local.contains(d))
            {
                local.insert(id);
            }
        }
        let mut keep = FxHashSet::default();
        for id in (from as u32..self.rows.len() as u32).rev() {
            if let Some(r) = &self.rows[id as usize]
                && (keep.contains(&id) || !local.contains(&id))
            {
                keep.extend(r.rows.iter().copied());
            }
        }
        for id in local.into_iter().filter(|id| !keep.contains(id)) {
            let row = self.rows[id as usize].take().expect("valid row");
            let edges = row
                .reads
                .iter()
                .filter(|(b, _)| matches!(b, Block::Edge(..)));
            edges.for_each(|&(b, v)| _ = seen.reads.entry(b).or_insert(v));
            seen.rows.remove(&id);
            self.forget(id, &row.key);
        }
    }
    fn forget(&mut self, id: u32, key: &Key) {
        let hash = FxBuildHasher.hash_one(key);
        if let Ok(e) = self.derived.find_entry(hash, |&x| x == id) {
            e.remove();
        }
    }
    fn valid(&mut self, id: u32) -> bool {
        let Some(mut row) = self.rows[id as usize].take() else {
            return false;
        };
        let ok = row.checked == self.epoch
            || row.reads.iter().all(|(b, v)| self.version(*b) == *v)
                && stacker::maybe_grow(1 << 16, 1 << 22, || {
                    row.rows.iter().all(|&d| self.valid(d))
                });
        if ok {
            row.checked = self.epoch;
            self.rows[id as usize] = Some(row);
        } else {
            self.forget(id, &row.key);
        }
        ok
    }
    pub fn insert(&mut self, key: Key, vals: Vals, deps: &mut Deps) -> (u32, &mut Row) {
        let (id, hash) = (self.rows.len() as u32, FxBuildHasher.hash_one(&key));
        self.rows.push(Some(Box::new(Row {
            key,
            vals: vals.into_iter().collect(),
            reads: deps.reads.drain().collect(),
            rows: deps.rows.drain().collect(),
            extra: None,
            checked: 0,
        })));
        let rows = &self.rows;
        let rehash =
            |&i: &u32| FxBuildHasher.hash_one(&rows[i as usize].as_ref().expect("row").key);
        self.derived.insert_unique(hash, id, rehash);
        (id, self.rows[id as usize].as_mut().expect("new row"))
    }
    pub fn changed(&self, id: u32, memo: &mut FxHashMap<u32, bool>) -> bool {
        if let Some(&c) = memo.get(&id) {
            return c;
        }
        let c = self.rows[id as usize].as_ref().is_some_and(|r| {
            r.reads
                .iter()
                .any(|(b, v)| matches!(b, Block::Edge(..)) && self.version(*b) != *v)
                || stacker::maybe_grow(1 << 16, 1 << 22, || {
                    r.rows.iter().any(|&d| self.changed(d, memo))
                })
        });
        memo.insert(id, c);
        c
    }
    pub fn reset(&mut self) {
        (self.rows, self.derived, self.sets) = Default::default();
        for file in &mut self.files {
            file.version = 0;
            file.edges.values_mut().for_each(|a| a.version = 0);
        }
    }
    pub fn tree_mut(&mut self, f: u32) -> &mut Tree {
        let file = &mut self.files[f as usize];
        file.version += 1;
        file.memo.clear();
        self.epoch += 1;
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
            self.epoch += 1;
        }
    }
    pub fn edges(&self, kind: u16, at: Loc, slot: usize) -> &[Edge] {
        let a = self.files[at.tree as usize].edges.get(&(kind, slot));
        a.and_then(|a| a.out.get(&at.node))
            .map_or(&[], Vec::as_slice)
    }
}
