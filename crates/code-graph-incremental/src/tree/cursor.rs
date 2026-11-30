use std::ops::ControlFlow;

use super::{Edge, Node, Tree};
use crate::sentinel::Meter;

pub enum Step<R> {
    Into,
    Over,
    Out(R),
}

/// The trees a walk reaches by file index: every tree set's trees, in the
/// pipeline's order and numbered across the sets, and which sets it reads.
pub enum Trees<'a> {
    One(&'a Tree),
    Sets(&'a [&'a [Tree]], u64),
}

impl Copy for Trees<'_> {}
impl Clone for Trees<'_> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a> Trees<'a> {
    pub fn get(self, fi: u32) -> &'a Tree {
        match self {
            Trees::One(tree) => tree,
            Trees::Sets(sets, _) => {
                let mut at = fi as usize;
                for set in sets {
                    match set.get(at) {
                        Some(tree) => return tree,
                        None => at -= set.len(),
                    }
                }
                panic!("file index {fi} names no tree")
            }
        }
    }

    /// The set tree `fi` belongs to.
    pub fn set_of(self, fi: u32) -> usize {
        match self {
            Trees::One(_) => 0,
            Trees::Sets(sets, _) => {
                let mut at = fi as usize;
                for (set, trees) in sets.iter().enumerate() {
                    if at < trees.len() {
                        return set;
                    }
                    at -= trees.len();
                }
                panic!("file index {fi} names no tree")
            }
        }
    }

    /// The file indexes of set `set`'s trees, if the walk reads it.
    pub fn range(self, set: usize) -> std::ops::Range<u32> {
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

pub struct Cursor<'a> {
    trees: Trees<'a>,
    fi: u32,
    id: u32,
    /// The run's budget; iterating steps count against it and end once it is killed.
    meter: Option<&'a Meter<'a>>,
}

/// Cursors cross threads once trees are shared between workers.
const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<Cursor<'_>>();
};

impl Copy for Cursor<'_> {}
impl Clone for Cursor<'_> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a> Cursor<'a> {
    pub fn new(trees: Trees<'a>, fi: u32, id: u32) -> Self {
        Self {
            trees,
            fi,
            id,
            meter: None,
        }
    }
    pub fn metered(self, meter: &'a Meter<'a>) -> Self {
        Self {
            meter: Some(meter),
            ..self
        }
    }
    #[inline]
    fn go(self) -> bool {
        self.meter.is_none_or(Meter::tick)
    }
    pub(crate) fn tree(self) -> &'a Tree {
        self.trees.get(self.fi)
    }
    pub fn node(self) -> &'a Node {
        self.tree().node(self.id)
    }
    fn at(self, id: u32) -> Self {
        Self { id, ..self }
    }
    pub fn index(self) -> u32 {
        self.id
    }
    pub fn fi(self) -> u32 {
        self.fi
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
        self.tree().parent(self.id).map(|id| self.at(id))
    }

    pub fn children(self) -> impl Iterator<Item = Self> + 'a {
        std::iter::successors(self.tree().first_child(self.id), move |&id| {
            self.tree().next_sibling(id)
        })
        .take_while(move |_| self.go())
        .map(move |id| self.at(id))
    }

    pub fn children_rev(self) -> impl Iterator<Item = Self> + 'a {
        std::iter::successors(self.tree().last_child(self.id), move |&id| {
            self.tree().previous_sibling(id)
        })
        .take_while(move |_| self.go())
        .map(move |id| self.at(id))
    }

    fn first_child(self) -> Option<Self> {
        self.tree().first_child(self.id).map(|id| self.at(id))
    }

    pub fn descendants(self) -> impl Iterator<Item = Self> + 'a {
        self.walk()
    }
    pub fn ancestors(self) -> impl Iterator<Item = Self> + 'a {
        std::iter::successors(self.parent(), |node| node.parent()).take_while(|node| node.go())
    }
    pub fn walk(self) -> Walk<'a> {
        Walk {
            root: self,
            next: self.first_child(),
            last: None,
        }
    }
    pub fn jump(self, fi: u32, id: u32) -> Self {
        Self { fi, id, ..self }
    }

    pub fn descend<R>(self, mut visitor: impl FnMut(Self) -> Step<R>) -> Option<R> {
        self.walk().run(|node, walk| match visitor(node) {
            Step::Out(value) => ControlFlow::Break(value),
            Step::Over => {
                walk.skip_subtree();
                ControlFlow::Continue(())
            }
            Step::Into => ControlFlow::Continue(()),
        })
    }

    pub fn for_each(self, mut visitor: impl FnMut(Self, &mut Walk<'a>)) {
        self.walk().run(|node, walk| {
            visitor(node, walk);
            ControlFlow::<()>::Continue(())
        });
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

    pub fn enclosing(self, pred: impl Fn(Self) -> bool) -> Option<Self> {
        self.ancestors().find(|&node| pred(node))
    }
}

pub struct Walk<'a> {
    root: Cursor<'a>,
    next: Option<Cursor<'a>>,
    last: Option<Cursor<'a>>,
}

impl<'a> Iterator for Walk<'a> {
    type Item = Cursor<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        let node = self.next.filter(|node| node.go())?;
        self.next = node.first_child().or_else(|| self.after(node));
        self.last = Some(node);
        Some(node)
    }
}

impl<'a> Walk<'a> {
    fn after(&self, mut node: Cursor<'a>) -> Option<Cursor<'a>> {
        while node.id != self.root.id {
            if let Some(id) = node.tree().next_sibling(node.id) {
                return Some(node.at(id));
            }
            node = node.parent()?;
        }
        None
    }

    pub fn skip_subtree(&mut self) {
        if let Some(node) = self.last.take() {
            self.next = self.after(node);
        }
    }

    pub fn run<B>(
        mut self,
        mut visitor: impl FnMut(Cursor<'a>, &mut Self) -> ControlFlow<B>,
    ) -> Option<B> {
        while let Some(node) = self.next() {
            if let ControlFlow::Break(value) = visitor(node, &mut self) {
                return Some(value);
            }
        }
        None
    }
}

impl Tree {
    pub fn cursor(&self, id: u32) -> Cursor<'_> {
        Cursor::new(Trees::One(self), 0, id)
    }
    pub fn root(&self) -> Cursor<'_> {
        self.cursor(self.root)
    }
    pub fn len(&self) -> u32 {
        self.root().size()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'a> Cursor<'a> {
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
    pub fn child_sym_of_kind(self, kind: u16) -> Option<u32> {
        self.children()
            .find(|node| node.kind() == kind)
            .and_then(|node| node.sym_opt())
    }
    pub fn children_of(self, kind: impl Into<u16>) -> impl Iterator<Item = Self> + 'a {
        let kind = kind.into();
        self.children()
            .filter(move |node| node.is(kind) && node.sym_opt().is_some())
    }
    pub fn follow(self, edge: &Edge) -> Self {
        self.jump(edge.to_tree, edge.to_node)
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
