use super::{Building, Frozen, IndexCache, NodeSpec, Tree, TreeData};
use crate::base::id::Id;
use crate::sentinel::TreeMeter;
use crate::tree::symbols::TreeSet;

pub enum Trees<'a> {
    One(&'a TreeData),
    Sets(&'a [Part<'a>], u64),
}

#[derive(Clone, Copy)]
pub enum Part<'a> {
    Building(&'a [Tree<Building>]),
    Frozen {
        trees: &'a [Tree<Frozen>],
        caches: &'a [IndexCache],
        group: &'a [u32],
    },
}

impl<'a> From<&'a [Tree<Building>]> for Part<'a> {
    fn from(trees: &'a [Tree<Building>]) -> Self {
        Part::Building(trees)
    }
}

impl<'a> From<&'a [Tree<Frozen>]> for Part<'a> {
    fn from(trees: &'a [Tree<Frozen>]) -> Self {
        Part::Frozen {
            trees,
            caches: &[],
            group: &[],
        }
    }
}

impl<'a> Part<'a> {
    pub(crate) fn len(self) -> usize {
        match self {
            Part::Building(trees) => trees.len(),
            Part::Frozen { trees, .. } => trees.len(),
        }
    }

    fn get(self, at: usize) -> Option<&'a TreeData> {
        match self {
            Part::Building(trees) => trees.get(at).map(|t| &**t),
            Part::Frozen { trees, .. } => trees.get(at).map(|t| &**t),
        }
    }
}

impl Copy for Trees<'_> {}
impl Clone for Trees<'_> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a> Trees<'a> {
    pub(crate) fn get(self, ti: Id<Tree>) -> &'a TreeData {
        match self {
            Trees::One(tree) => tree,
            Trees::Sets(sets, _) => {
                let mut at = ti.index();
                for set in sets {
                    match set.get(at) {
                        Some(tree) => return tree,
                        None => at -= set.len(),
                    }
                }
                panic!("tree index {ti} names no tree")
            }
        }
    }

    pub(crate) fn indexes(self, ti: Id<Tree>) -> Option<&'a IndexCache> {
        let Trees::Sets(sets, _) = self else {
            return None;
        };
        let mut at = ti.index();
        for set in sets {
            match set {
                _ if at >= set.len() => at -= set.len(),
                Part::Frozen { caches, group, .. } => {
                    return group.get(at).and_then(|&g| caches.get(g as usize));
                }
                Part::Building(_) => return None,
            }
        }
        panic!("tree index {ti} names no tree")
    }

    pub(crate) fn set_of(self, ti: Id<Tree>) -> Id<TreeSet> {
        match self {
            Trees::One(_) => Id::new(0),
            Trees::Sets(sets, _) => {
                let mut at = ti.index();
                for (set, trees) in sets.iter().enumerate() {
                    if at < trees.len() {
                        return Id::new(set as u32);
                    }
                    at -= trees.len();
                }
                panic!("tree index {ti} names no tree")
            }
        }
    }

    pub(crate) fn range(self, set: Id<TreeSet>) -> std::ops::Range<u32> {
        let set = set.index();
        match self {
            Trees::One(_) => 0..u32::from(set == 0),
            Trees::Sets(sets, read) if read & (1 << set) != 0 => {
                let start: usize = sets[..set].iter().map(|s| s.len()).sum();
                start as u32..(start + sets[set].len()) as u32
            }
            Trees::Sets(..) => 0..0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeKey(pub(crate) Id<NodeSpec>);

pub struct Node<'a> {
    trees: Trees<'a>,
    ti: Id<Tree>,
    id: Id<NodeSpec>,
    meter: Option<&'a TreeMeter<'a>>,
}

const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<Node<'_>>();
};

impl Copy for Node<'_> {}
impl Clone for Node<'_> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a> Node<'a> {
    pub(crate) fn new(trees: Trees<'a>, ti: Id<Tree>, id: Id<NodeSpec>) -> Self {
        Self {
            trees,
            ti,
            id,
            meter: None,
        }
    }
    pub(crate) fn metered(self, meter: &'a TreeMeter<'a>) -> Self {
        Self {
            meter: Some(meter),
            ..self
        }
    }
    #[inline]
    fn go(self) -> bool {
        self.meter.is_none_or(TreeMeter::tick)
    }
    pub(crate) fn tree(self) -> &'a TreeData {
        self.trees.get(self.ti)
    }
    pub(crate) fn node(self) -> &'a NodeSpec {
        self.tree().node(self.id)
    }
    pub(crate) fn index(self) -> Id<NodeSpec> {
        self.id
    }
    pub fn key(self) -> NodeKey {
        NodeKey(self.id)
    }
    pub fn label(self) -> &'a str {
        &self.tree().label
    }
    pub fn source(self) -> &'a str {
        &self.tree().source
    }
    pub(crate) fn jump_in(self, node: u32) -> Self {
        Self {
            id: Id::new(node),
            ..self
        }
    }
    pub fn mount(self) -> Option<u32> {
        self.tree().mount.map(|m| m.pos)
    }
    pub fn tags(self) -> impl Iterator<Item = (u32, u32)> + 'a {
        let id = self.id;
        self.tree()
            .tags
            .get(&id)
            .into_iter()
            .flatten()
            .map(|tag| (tag.key, tag.val))
    }
    pub fn text(self, vocab: crate::tree::symbols::Vocab<'a>) -> &'a str {
        self.tree().text(self.id, vocab.0)
    }
    pub(crate) fn ti(self) -> Id<Tree> {
        self.ti
    }
    pub fn tag(self, key: u32) -> Option<u32> {
        self.tree().get_tag(self.id, key)
    }
    pub fn has_tag(self, key: u32) -> bool {
        self.tag(key).is_some()
    }
    pub fn size(self) -> u32 {
        self.descendants().count() as u32 + 1
    }
    pub fn parent(self) -> Option<Self> {
        let me = self.slot().unwrap_or(self);
        me.tree().parent(me.id).map(|id| me.at(id))
    }

    pub fn children(self) -> impl Iterator<Item = Self> + 'a {
        std::iter::successors(self.first_child(), |c| c.next_sibling())
            .take_while(move |_| self.go())
    }

    pub fn children_rev(self) -> impl Iterator<Item = Self> + 'a {
        std::iter::successors(self.tree().last_child(self.id).map(|id| self.at(id)), |c| {
            let me = c.slot().unwrap_or(*c);
            me.tree().previous_sibling(me.id).map(|id| me.at(id))
        })
        .take_while(move |_| self.go())
    }

    pub(crate) fn first_child(self) -> Option<Self> {
        self.tree().first_child(self.id).map(|id| self.at(id))
    }

    pub(crate) fn next_sibling(self) -> Option<Self> {
        let me = self.slot().unwrap_or(self);
        me.tree().next_sibling(me.id).map(|id| me.at(id))
    }

    fn crosses(self) -> bool {
        matches!(self.trees, Trees::Sets(..))
    }

    fn at(self, id: Id<NodeSpec>) -> Self {
        let tree = self.tree();
        match tree.mounts.iter().find(|&&(at, _)| at == id) {
            Some(&(_, pos)) if self.crosses() => {
                let ti = Id::new(self.ti.get() - tree.mount.map_or(0, |m| m.pos) + pos);
                Self {
                    ti,
                    id: self.trees.get(ti).root,
                    ..self
                }
            }
            _ => Self { id, ..self },
        }
    }

    fn slot(self) -> Option<Self> {
        let tree = self.tree();
        let m = tree
            .mount
            .filter(|_| self.id == tree.root && self.crosses())?;
        let ti = Id::new(self.ti.get() - m.pos + m.host);
        let host = self.trees.get(ti);
        let &(at, _) = host.mounts.iter().find(|&&(_, pos)| pos == m.pos)?;
        Some(Self { ti, id: at, ..self })
    }

    pub fn host_root(self) -> Self {
        let tree = self.tree();
        let ti =
            Id::new(self.ti.get() - tree.mount.filter(|_| self.crosses()).map_or(0, |m| m.pos));
        Self {
            ti,
            id: self.trees.get(ti).root,
            ..self
        }
    }

    pub(crate) fn loc(self) -> (Id<Tree>, Id<NodeSpec>) {
        (self.ti, self.id)
    }

    pub fn descendants(self) -> impl Iterator<Item = Self> + 'a {
        self.walk()
    }
    pub fn subtree(self) -> impl Iterator<Item = Self> + 'a {
        std::iter::once(self).chain(self.walk())
    }
    pub fn ancestors(self) -> impl Iterator<Item = Self> + 'a {
        std::iter::successors(self.parent(), |node| node.parent()).take_while(|node| node.go())
    }
    fn walk(self) -> Walk<'a> {
        Walk {
            root: self,
            next: self.first_child(),
            last: None,
        }
    }
    pub(crate) fn jump(self, ti: Id<Tree>, id: Id<NodeSpec>) -> Self {
        Self { ti, id, ..self }
    }

    pub fn descendants_pruned(
        self,
        prune: impl Fn(Self) -> bool + 'a,
    ) -> impl Iterator<Item = Self> + 'a {
        let mut walk = self.walk();
        std::iter::from_fn(move || {
            let node = walk.next()?;
            if prune(node) {
                walk.skip_subtree();
            }
            Some(node)
        })
    }
}

struct Walk<'a> {
    root: Node<'a>,
    next: Option<Node<'a>>,
    last: Option<Node<'a>>,
}

impl<'a> Iterator for Walk<'a> {
    type Item = Node<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        let node = self.next.filter(|node| node.go())?;
        self.next = node.first_child().or_else(|| self.after(node));
        self.last = Some(node);
        Some(node)
    }
}

impl<'a> Walk<'a> {
    fn after(&self, mut node: Node<'a>) -> Option<Node<'a>> {
        while node.loc() != self.root.loc() {
            if let Some(next) = node.next_sibling() {
                return Some(next);
            }
            node = node.parent()?;
        }
        None
    }

    fn skip_subtree(&mut self) {
        if let Some(node) = self.last.take() {
            self.next = self.after(node);
        }
    }
}

impl TreeData {
    pub(crate) fn cursor(&self, id: Id<NodeSpec>) -> Node<'_> {
        Node::new(Trees::One(self), Id::default(), id)
    }
    pub fn root(&self) -> Node<'_> {
        self.cursor(self.root)
    }
    pub fn node_count(&self) -> u32 {
        self.root().size()
    }
}

impl<'a> Node<'a> {
    pub fn kind(self) -> u16 {
        self.node().kind
    }
    pub fn sym(self) -> u32 {
        self.node().sym
    }
    pub fn sym_opt(self) -> Option<u32> {
        Some(self.sym()).filter(|&sym| sym != 0)
    }
    pub fn is(self, kind: impl Into<u16>) -> bool {
        self.kind() == kind.into()
    }
    pub fn named(self) -> bool {
        self.node().named
    }
    pub fn lifted(self) -> bool {
        self.node().lifted
    }
    pub fn labelled(self) -> bool {
        self.node().labelled
    }
    pub fn field(self) -> u16 {
        self.node().field
    }
    pub fn start(self) -> u32 {
        self.node().start
    }
    pub fn end(self) -> u32 {
        self.node().end
    }
    pub fn start_row(self) -> u32 {
        self.node().start_row
    }
    pub fn start_col(self) -> u32 {
        self.node().start_col
    }
    pub fn end_row(self) -> u32 {
        self.node().end_row
    }
    pub fn end_col(self) -> u32 {
        self.node().end_col
    }
    pub fn children_of(self, kind: impl Into<u16>) -> impl Iterator<Item = Self> + 'a {
        let kind = kind.into();
        self.children()
            .filter(move |node| node.is(kind) && node.sym_opt().is_some())
    }
    pub fn child(self, kind: impl Into<u16>) -> Option<Self> {
        let kind = kind.into();
        self.children().find(|node| node.is(kind))
    }
    pub fn child_sym(self, kind: impl Into<u16>) -> Option<u32> {
        self.child(kind).and_then(|node| node.sym_opt())
    }
    pub fn has(self, kind: impl Into<u16>) -> bool {
        self.child(kind).is_some()
    }
}
