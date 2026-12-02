mod arena;
mod cursor;
mod node;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::Id;
pub use crate::edge::{EDGE_ATTRIBUTES, Edge, EdgeAttribute, EdgeKind};
use crate::state::{Stage, State};
use arena::Entry;
pub use cursor::{Cursor, Part, Trees};
pub use node::{Node, Tag};

/// A tree's reads: what cursors and every stage of a tree see.
#[derive(Clone)]
pub struct TreeData {
    pub(crate) nodes: Vec<Entry>,
    free: Vec<Id<Node>>,
    retired: Vec<Id<Node>>,
    numbering: Numbering,
    pub root: Id<Node>,
    pub label: String,
    pub tags: FxHashMap<Id<Node>, SmallVec<[Tag; 2]>>,
    pub source: std::sync::Arc<str>,
    /// Where this tree hangs, when a host tree mounts it.
    pub mount: Option<Mount>,
    /// The trees mounted in this tree, as (mount point, position in the
    /// group). A mount point is a leaf that holds the mounted tree's place
    /// among its siblings.
    pub mounts: Vec<(Id<Node>, u32)>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Numbering {
    #[default]
    Open,
    Preorder,
    Kept,
}

/// A tree in stage `S`: a [`Building`] tree takes every [`crate::Edit`], and
/// [`Tree::freeze`] turns it into a [`Frozen`] one, which takes only tags
/// through [`tag`].
#[derive(Clone)]
pub struct Tree<S: Stage = Frozen>(State<TreeData, S>);

#[derive(Clone, Copy, Default)]
pub struct Building;

#[derive(Clone, Copy, Default)]
pub struct Frozen;

impl Stage for Building {
    type Write = crate::Edit;
    const NAME: &'static str = "building";
}

impl Stage for Frozen {
    type Write = crate::Tag;
    const NAME: &'static str = "frozen";
}

/// The trees whose nodes can change.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is frozen and cannot be edited",
    note = "trees freeze after the build phases"
)]
pub trait Editable {}

impl Editable for Tree<Building> {}

impl<S: Stage> std::ops::Deref for Tree<S> {
    type Target = TreeData;

    fn deref(&self) -> &TreeData {
        &self.0
    }
}

impl<S: Stage> std::ops::DerefMut for Tree<S>
where
    Self: Editable,
{
    fn deref_mut(&mut self) -> &mut TreeData {
        &mut self.0.data
    }
}

impl Tree<Building> {
    pub(crate) fn from_data(data: TreeData) -> Self {
        Self(State {
            data,
            stage: Building,
        })
    }

    /// Ends the tree's writes. The first
    /// freeze drops removed slots and numbers the nodes in preorder; a later
    /// one keeps every id.
    pub fn freeze(mut self) -> Tree<Frozen> {
        if self.numbering == Numbering::Open {
            self.compact();
            self.numbering = Numbering::Preorder;
        }
        self.seal()
    }

    /// The same tree, frozen as it stands.
    fn seal(self) -> Tree<Frozen> {
        Tree(self.0.transition(Frozen))
    }
}

impl Tree<Frozen> {
    pub fn thaw(self) -> Tree<Building> {
        let mut tree = Tree(self.0.transition(Building));
        tree.numbering = Numbering::Kept;
        tree
    }
}

/// One tree set's trees, all in one stage. A frozen set holds each group's
/// index pieces, which every write drops, and the group of each tree.
pub enum Set {
    Building(Vec<Tree<Building>>),
    Frozen {
        trees: Vec<Tree>,
        caches: Vec<IndexCache>,
        group: Vec<u32>,
    },
}

impl Set {
    pub fn frozen(trees: Vec<Tree>) -> Set {
        let group = groups_of(&trees);
        let caches = (0..group.last().map_or(0, |&g| g as usize + 1))
            .map(|_| IndexCache::default())
            .collect();
        Set::Frozen {
            trees,
            caches,
            group,
        }
    }

    pub fn part(&self) -> Part<'_> {
        match self {
            Set::Building(trees) => Part::Building(trees),
            Set::Frozen {
                trees,
                caches,
                group,
            } => Part::Frozen {
                trees,
                caches,
                group,
            },
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.part().len()
    }

    pub fn thaw(self) -> Set {
        match self {
            Set::Frozen { trees, .. } => Set::Building(trees.into_iter().map(Tree::thaw).collect()),
            building => building,
        }
    }

    /// The set's trees, frozen; a building set freezes as it stands.
    pub fn into_frozen(self) -> Vec<Tree> {
        match self {
            Set::Building(trees) => trees.into_iter().map(Tree::freeze).collect(),
            Set::Frozen { trees, .. } => trees,
        }
    }
}

pub(crate) fn groups_of<S: Stage>(trees: &[Tree<S>]) -> Vec<u32> {
    let mut at = 0u32;
    trees
        .iter()
        .enumerate()
        .map(|(k, tree)| {
            if k > 0 && tree.mount.is_none() {
                at += 1;
            }
            at
        })
        .collect()
}

/// Tags node `node` of a frozen tree.
pub fn tag(tree: &mut Tree<Frozen>, node: Id<Node>, key: u32, val: u32) {
    tree.0.data.set_tag(node, key, val);
}

/// Freezes an input's group, its own tree first and then those mounted in
/// it: keeps each tree's vocabulary, seats each mounted root on its mount
/// point, and, on the group's first freeze, orders the mounted trees by
/// where they sit in the group; a refreeze keeps every tree's place.
pub fn freeze_group(mut group: Vec<Tree<Building>>, symbols: &crate::intern::Symbols) -> Vec<Tree> {
    group.iter_mut().for_each(|t| t.keep_vocabulary(symbols));
    seat_mounted_roots(&mut group);
    if group[0].numbering == Numbering::Open {
        order_mounted(&mut group);
    }
    group.into_iter().map(Tree::freeze).collect()
}

/// Gives each mounted tree's root its mount point's flags, which keeping
/// the vocabulary set on the mount point.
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

/// A mounted tree's place: a group is a host tree and the trees
/// mounted in it, side by side with the host first, so positions count from it.
#[derive(Clone, Copy, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Mount {
    /// This tree's position in its group.
    pub pos: u32,
    /// The host tree's position in the group.
    pub host: u32,
    /// The name of the frontend that parsed it.
    pub frontend: u32,
}

/// One declared index's entries in one group's trees: the matching nodes by
/// (anchor node, key text), each node a (position in the group, node) pair.
/// The anchor is the scope node for a scope index and the whole group otherwise.
pub type Piece = FxHashMap<((u32, Id<Node>), u32), Vec<(u32, Id<Node>)>>;

/// A group's piece of each declared index, built the first time a lookup
/// needs it.
#[derive(Clone, Default)]
pub struct IndexCache(std::sync::OnceLock<Box<[std::sync::OnceLock<Piece>]>>);

impl IndexCache {
    pub fn piece(&self, count: usize, id: usize, build: impl FnOnce() -> Piece) -> &Piece {
        self.0
            .get_or_init(|| (0..count).map(|_| std::sync::OnceLock::new()).collect())[id]
            .get_or_init(build)
    }
}

/// Puts a group's mounted trees in the order their roots appear in the
/// group's tree order, `group[0]` the host tree.
fn order_mounted(group: &mut Vec<Tree<Building>>) {
    if group.len() < 3 {
        return;
    }
    let order: Vec<u32> = {
        let parts = [Part::from(&group[..])];
        Cursor::new(Trees::Sets(&parts, 1), Id::default(), group[0].root)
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
        tree.mounts
            .iter_mut()
            .for_each(|(_, p)| *p = to[*p as usize]);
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
    pub fn keeps_ids(&self) -> bool {
        self.numbering == Numbering::Kept
    }

    pub fn set_tag(&mut self, node: Id<Node>, key: u32, val: u32) {
        let tags = self.tags.entry(node).or_default();
        if let Some(tag) = tags.iter_mut().find(|tag| tag.key == key) {
            tag.val = val;
        } else {
            tags.push(Tag { key, val });
        }
    }

    pub fn get_tag(&self, node: Id<Node>, key: u32) -> Option<u32> {
        self.tags
            .get(&node)
            .and_then(|tags| tags.iter().find(|tag| tag.key == key))
            .map(|tag| tag.val)
    }
}
