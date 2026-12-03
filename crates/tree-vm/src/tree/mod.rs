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
pub use view::{Layout, Slot, Trees};

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TreeData {
    pub(crate) nodes: Vec<Entry>,
    free: Vec<Id<NodeSpec>>,
    retired: Vec<Id<NodeSpec>>,
    numbering: Numbering,
    pub root: Id<NodeSpec>,
    pub name: String,
    pub grammar: String,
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
        self.settle();
        Tree::from_data(self.data)
    }

    /// Numbers an open tree in preorder once; later writes keep the numbers.
    pub(crate) fn settle(&mut self) {
        if self.numbering == Numbering::Open {
            self.compact();
            self.numbering = Numbering::Preorder;
        }
        self.kinds = self.kind_set();
    }

    pub(crate) fn reopen(&mut self) {
        if self.numbering == Numbering::Preorder {
            self.numbering = Numbering::Kept;
        }
    }
}

impl Tree<Frozen> {
    pub fn thaw(self) -> Tree<Building> {
        let mut tree = self.open();
        tree.numbering = Numbering::Kept;
        tree
    }

    pub(crate) fn open(self) -> Tree<Building> {
        Tree::from_data(self.data)
    }
}

pub(crate) fn settle_group(group: &mut Vec<Tree<Building>>, vocab: Vocab) {
    if group[0].numbering == Numbering::Open {
        order_mounted(group);
    }
    settle_slice(group, vocab);
}

/// Settles a group whose trees already have their final order.
pub(crate) fn settle_slice(group: &mut [Tree<Building>], vocab: Vocab) {
    group.iter_mut().for_each(|t| t.keep_vocabulary(vocab));
    seat_mounted_roots(group);
    group.iter_mut().for_each(Tree::settle);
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
        Node::new(Trees::Own(Id::new(0), group), Id::default(), group[0].root)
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
