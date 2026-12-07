use rustc_hash::FxHashMap;

use crate::base::{Loc, Val, Vals};
use crate::tree::{Node, Tree};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Block {
    Tree(u32),
    Edge(u32, u16, bool),
    Set(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub other: Loc,
    pub site: Option<Loc>,
    pub resolution: u32,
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
    pub edges: Vec<[Adjacency; 2]>,
    pub set: u32,
    pub scope: u32,
}

pub type Reads = FxHashMap<Block, u64>;

#[derive(Clone, PartialEq, Eq, Hash)]
pub enum Key {
    Call(u32, Vec<Val>),
    Index(usize, Vec<Val>),
    Owner(u32),
}

#[derive(Clone, Default)]
pub struct Row {
    pub vals: Vals,
    pub reads: Reads,
    pub wrote: Vec<(u16, Loc, Edge)>,
    pub out: Vec<u8>,
    pub map: FxHashMap<u32, Vec<Loc>>,
}

#[derive(Clone, Default)]
pub struct Store {
    pub files: Vec<File>,
    pub kinds: usize,
    pub derived: FxHashMap<Key, Row>,
    pub sets: FxHashMap<u32, u64>,
}

impl Store {
    pub fn add(&mut self, mut tree: Tree, set: u32, scope: u32) -> u32 {
        let root = tree.root;
        tree.set_tag(
            root,
            crate::base::intern("root"),
            crate::base::Val::sym("true"),
        );
        self.files.push(File {
            tree,
            version: 0,
            edges: vec![Default::default(); self.kinds],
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
    pub fn version(&self, b: Block) -> u64 {
        match b {
            Block::Tree(f) => self.files[f as usize].version,
            Block::Edge(f, k, d) => self.files[f as usize].edges[k as usize][d as usize].version,
            Block::Set(s) => self.sets.get(&s).copied().unwrap_or(0),
        }
    }
    pub fn row(&self, key: &Key) -> Option<&Row> {
        self.derived
            .get(key)
            .filter(|r| r.reads.iter().all(|(b, v)| self.version(*b) == *v))
    }
    pub fn tree_mut(&mut self, f: u32) -> &mut Tree {
        let file = &mut self.files[f as usize];
        file.version += 1;
        *self.sets.entry(file.set).or_default() += 1;
        &mut file.tree
    }
    pub fn link(&mut self, kind: u16, from: Loc, e: Edge) {
        let fwd = &mut self.files[from.tree as usize].edges[kind as usize][0];
        let list = fwd.out.entry(from.node).or_default();
        if list.contains(&e) {
            return;
        }
        list.push(e);
        fwd.version += 1;
        if let Some(s) = e.site {
            let by = &mut self.files[s.tree as usize].edges[kind as usize][1];
            by.out.entry(s.node).or_default().push(e);
            by.version += 1;
        }
    }
    pub fn unlink(&mut self, kind: u16, from: Loc, e: Edge) {
        let fwd = &mut self.files[from.tree as usize].edges[kind as usize][0];
        fwd.out.entry(from.node).or_default().retain(|x| *x != e);
        fwd.version += 1;
        if let Some(s) = e.site {
            let by = &mut self.files[s.tree as usize].edges[kind as usize][1];
            by.out.entry(s.node).or_default().retain(|x| *x != e);
            by.version += 1;
        }
    }
    pub fn edges(&self, kind: u16, at: Loc, by_site: bool) -> &[Edge] {
        let a = &self.files[at.tree as usize].edges[kind as usize][by_site as usize];
        a.out.get(&at.node).map_or(&[], |v| v.as_slice())
    }
    pub fn clear_edges(&mut self) {
        for f in &mut self.files {
            for a in f.edges.iter_mut().flatten() {
                a.out.clear();
                a.version += 1;
            }
        }
    }
}
