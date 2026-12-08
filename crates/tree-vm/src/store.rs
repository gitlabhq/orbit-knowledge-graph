use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::{Loc, Val, Vals, intern};
use crate::tree::{Node, Tree};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Block {
    Tree(u32),
    Edge(u32, u16, usize),
    Set(u32),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub other: Loc,
    pub attrs: Box<[Val]>,
}

#[derive(Clone, Default)]
pub struct Adjacency {
    pub version: u64,
    pub out: FxHashMap<u32, Vec<Edge>>,
}

#[derive(Clone)]
pub struct File {
    pub tree: Tree,
    pub version: u64,
    pub edges: std::collections::BTreeMap<(u16, usize), Adjacency>,
    pub set: u32,
    pub scope: u32,
    pub memo: FxHashMap<(usize, u32, u32), u32>,
}

pub type Reads = FxHashMap<Block, u64>;

#[derive(Clone, PartialEq, Eq, Hash)]
pub enum Key {
    Call(u32, Vec<Val>),
    Index(usize, Vec<Val>),
}

#[derive(Clone, Default)]
pub struct Deps {
    pub reads: Reads,
    pub rows: FxHashSet<u32>,
}

#[derive(Clone, Default)]
pub struct Row {
    pub vals: Vals,
    pub reads: Box<[(Block, u64)]>,
    pub rows: Box<[u32]>,
    pub wrote: Box<[(u16, Loc, Edge)]>,
    pub out: Box<[u8]>,
    pub map: Option<Box<FxHashMap<u32, Vec<Loc>>>>,
    pub checked: u64,
}

#[derive(Clone, Default)]
pub struct Store {
    pub files: Vec<File>,
    pub derived: FxHashMap<Key, u32>,
    pub rows: Vec<Option<Box<Row>>>,
    pub epoch: u64,
    pub sets: FxHashMap<u32, u64>,
    pub owners: FxHashMap<(u16, Loc, Edge), u32>,
    pub regexes: FxHashMap<&'static str, std::sync::Arc<regex::Regex>>,
}

impl Store {
    pub fn add(&mut self, mut tree: Tree, set: u32, scope: u32) -> u32 {
        let root = tree.root;
        tree.set_tag(root, intern("root"), Val::sym("true"));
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
    pub fn version(&self, b: Block) -> u64 {
        match b {
            Block::Tree(f) => self.files[f as usize].version,
            Block::Edge(f, k, d) => {
                (self.files[f as usize].edges.get(&(k, d))).map_or(0, |a| a.version)
            }
            Block::Set(s) => self.sets.get(&s).copied().unwrap_or(0),
        }
    }
    pub fn row(&mut self, key: &Key) -> Option<u32> {
        let id = *self.derived.get(key)?;
        (id as usize >= self.rows.len() || self.valid(id)).then_some(id)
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
        }
        ok
    }
    pub fn insert(&mut self, key: Key, vals: Vals, deps: &mut Deps) -> (u32, &mut Row) {
        let id = self.rows.len() as u32;
        self.derived.insert(key, id);
        let row = Row {
            vals,
            reads: deps.reads.drain().collect(),
            rows: deps.rows.drain().collect(),
            ..Row::default()
        };
        let row = self.rows.push_mut(Some(Box::new(row)));
        (id, row.as_mut().expect("new row"))
    }
    pub fn collect(&self, id: u32, into: &mut Deps) {
        let mut stack = vec![id];
        while let Some(id) = stack.pop() {
            if let Some(row) = self.rows[id as usize]
                .as_ref()
                .filter(|_| into.rows.insert(id))
            {
                for (b, v) in &row.reads {
                    into.reads.entry(*b).or_insert(*v);
                }
                stack.extend(&row.rows);
            }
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
