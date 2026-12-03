pub(crate) mod edge;
pub(crate) mod graph;
pub(crate) mod symbols;
pub(crate) mod value;
pub use symbols::Vocab;
#[cfg(feature = "testkit")]
pub use symbols::Vocabulary;

mod arena;
mod build;
mod cursor;
pub(crate) mod edit;
pub(crate) mod group;
mod node;
mod view;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::id::Id;
pub use crate::tree::edge::{EDGE_ATTRIBUTES, Edge, EdgeAttribute, EdgeKind};
use arena::Entry;
pub use build::{NodeRef, TreeBuilder};
pub use cursor::Node;
pub use group::GroupIds;
pub use node::{NodeSpec, Tag};
pub use view::{Part, Trees};

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TreeData {
    pub(crate) nodes: Vec<Entry>,
    free: Vec<Id<NodeSpec>>,
    retired: Vec<Id<NodeSpec>>,
    numbering: Numbering,
    pub root: Id<NodeSpec>,
    pub label: String,
    #[rkyv(with = rkyv::with::AsVec)]
    pub tags: FxHashMap<Id<NodeSpec>, SmallVec<[Tag; 2]>>,
    #[rkyv(with = rkyv::with::Skip)]
    pub source: std::sync::Arc<str>,
    #[rkyv(with = rkyv::with::Skip)]
    pub origin: Option<std::sync::Arc<crate::base::error::Origin>>,
    pub mount: Option<Mount>,
    #[rkyv(with = rkyv::with::AsVec)]
    pub mounts: FxHashMap<Id<NodeSpec>, u32>,
    #[rkyv(with = rkyv::with::Skip)]
    kinds: Box<[u64]>,
    pub guards: Vec<u32>,
}

#[derive(
    Clone, Copy, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub(crate) enum Numbering {
    #[default]
    Open,
    Preorder,
    Kept,
}

pub struct Tree<S = Frozen> {
    data: TreeData,
    stage: std::marker::PhantomData<S>,
}

impl<S> Clone for Tree<S> {
    fn clone(&self) -> Self {
        Self::from_data(self.data.clone())
    }
}

pub struct Building;

pub struct Frozen;

impl<S> std::ops::Deref for Tree<S> {
    type Target = TreeData;

    fn deref(&self) -> &TreeData {
        &self.data
    }
}

impl std::ops::DerefMut for Tree<Building> {
    fn deref_mut(&mut self) -> &mut TreeData {
        &mut self.data
    }
}

impl<S> Tree<S> {
    pub(crate) fn from_data(data: TreeData) -> Self {
        Self {
            data,
            stage: std::marker::PhantomData,
        }
    }
}

impl Tree<Building> {
    pub fn freeze(mut self) -> Tree<Frozen> {
        if self.numbering == Numbering::Open {
            self.compact();
            self.numbering = Numbering::Preorder;
        }
        self.kinds = self.kind_set();
        Tree::from_data(self.data)
    }
}

impl Tree<Frozen> {
    pub fn thaw(self) -> Tree<Building> {
        let mut tree = Tree::from_data(self.data);
        tree.numbering = Numbering::Kept;
        tree
    }
}

pub enum Set {
    Building(Vec<Tree<Building>>),
    Frozen(Vec<Tree>),
}

impl Set {
    pub fn part(&self) -> Part<'_> {
        match self {
            Set::Building(trees) => Part::Building(trees),
            Set::Frozen(trees) => Part::Frozen(trees),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.part().len()
    }

    pub fn thaw(self) -> Set {
        match self {
            Set::Frozen(trees) => Set::Building(trees.into_iter().map(Tree::thaw).collect()),
            building => building,
        }
    }

    pub fn into_frozen(self) -> Vec<Tree> {
        match self {
            Set::Building(trees) => trees.into_iter().map(Tree::freeze).collect(),
            Set::Frozen(trees) => trees,
        }
    }
}

pub fn tag(tree: &mut Tree<Frozen>, node: Id<NodeSpec>, key: u32, val: u32) {
    tree.data.set_tag(node, key, val);
}

pub fn freeze_group(mut group: Vec<Tree<Building>>, vocab: Vocab) -> Vec<Tree> {
    group.iter_mut().for_each(|t| t.keep_vocabulary(vocab));
    seat_mounted_roots(&mut group);
    if group[0].numbering == Numbering::Open {
        order_mounted(&mut group);
    }
    group.into_iter().map(Tree::freeze).collect()
}

fn seat_mounted_roots(group: &mut [Tree<Building>]) {
    for k in 0..group.len() {
        for (at, pos) in group[k].mounts.clone() {
            if group[k].is_removed(at) {
                continue;
            }
            let point = *group[k].node(at);
            let tree = &mut group[pos as usize];
            let root = tree.root;
            let node = tree.node_mut(root);
            node.lifted = point.lifted;
            node.field = point.field;
        }
    }
}

#[derive(Clone, Copy, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Mount {
    pub pos: u32,
    pub host: u32,
    pub frontend: u32,
}

fn order_mounted(group: &mut Vec<Tree<Building>>) {
    if group.len() < 3 {
        return;
    }
    let order: Vec<u32> = {
        let parts = [Part::from(&group[..])];
        Node::new(Trees::Sets(&parts, 1), Id::default(), group[0].root)
            .subtree()
            .filter(|c| c.ti().get() != 0 && c.index() == c.tree().root)
            .map(|c| c.ti().get())
            .collect()
    };
    let mut to = vec![0u32; group.len()];
    for (new, &old) in order.iter().enumerate() {
        to[old as usize] = new as u32 + 1;
    }
    for tree in group.iter_mut() {
        if let Some(m) = &mut tree.mount {
            m.pos = to[m.pos as usize];
            m.host = to[m.host as usize];
        }
        tree.mounts.values_mut().for_each(|p| *p = to[*p as usize]);
    }
    let mut old: Vec<Option<Tree<Building>>> =
        std::mem::take(group).into_iter().map(Some).collect();
    group.push(old[0].take().expect("the group's own tree"));
    group.extend(
        order
            .iter()
            .map(|&o| old[o as usize].take().expect("a mounted tree")),
    );
}

impl TreeData {
    /// A superset of the kinds in the tree; an empty set means unknown.
    pub(crate) fn lacks(&self, kind: u16) -> bool {
        self.mounts.is_empty()
            && !self.kinds.is_empty()
            && self
                .kinds
                .get(usize::from(kind / 64))
                .is_none_or(|w| w & (1 << (kind % 64)) == 0)
    }

    pub(crate) fn note_kind(&mut self, kind: u16) {
        if self.kinds.is_empty() {
            return;
        }
        let at = usize::from(kind / 64);
        if at >= self.kinds.len() {
            let mut grown = self.kinds.to_vec();
            grown.resize(at + 1, 0);
            self.kinds = grown.into();
        }
        self.kinds[at] |= 1 << (kind % 64);
    }

    pub fn keeps_ids(&self) -> bool {
        self.numbering == Numbering::Kept
    }

    pub fn set_tag(&mut self, node: Id<NodeSpec>, key: u32, val: u32) {
        let tags = self.tags.entry(node).or_default();
        match tags.iter_mut().find(|tag| tag.key == key) {
            Some(tag) => tag.val = val,
            None => tags.push(Tag { key, val }),
        }
    }

    pub fn get_tag(&self, node: Id<NodeSpec>, key: u32) -> Option<u32> {
        self.tags
            .get(&node)
            .and_then(|tags| tags.iter().find(|tag| tag.key == key))
            .map(|tag| tag.val)
    }
}
