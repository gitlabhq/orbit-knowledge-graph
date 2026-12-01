use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use super::{Building, Editable, Node, Numbering, Tag, Tree, TreeData};
use crate::Id;
use crate::state::Stage;

pub(crate) const NONE: Id<Node> = Id::new(u32::MAX);

#[derive(Clone)]
pub(crate) struct Entry {
    node: Node,
    parent: Id<Node>,
    first_child: Id<Node>,
    last_child: Id<Node>,
    next_sibling: Id<Node>,
    previous_sibling: Id<Node>,
}

impl Entry {
    fn new(node: Node) -> Self {
        Self {
            node,
            parent: NONE,
            first_child: NONE,
            last_child: NONE,
            next_sibling: NONE,
            previous_sibling: NONE,
        }
    }

    fn removed(id: Id<Node>) -> Self {
        Self {
            parent: id,
            ..Self::new(Node::default())
        }
    }
}

fn held(id: Id<Node>) -> Option<Id<Node>> {
    (id != NONE).then_some(id)
}

impl Tree<Building> {
    pub fn with_capacity(capacity: usize, root_node: Node) -> Self {
        let mut nodes = Vec::with_capacity(capacity);
        nodes.push(Entry::new(root_node));
        Self::from_data(TreeData {
            nodes,
            free: Vec::new(),
            retired: Vec::new(),
            numbering: Numbering::Open,
            root: Id::default(),
            label: String::new(),
            tags: FxHashMap::default(),
            source: std::sync::Arc::from(""),
            mount: None,
            mounts: Vec::new(),
        })
    }

    pub fn new(root_node: Node) -> Self {
        Self::with_capacity(1, root_node)
    }

    /// An input's tree: its root over `source`, labelled with the input's label.
    pub fn for_source(capacity: usize, root_node: Node, label: &str, source: &str) -> Self {
        let mut tree = Self::with_capacity(capacity, root_node);
        tree.label = label.to_string();
        tree.source = std::sync::Arc::from(source);
        tree
    }

    /// A frozen tree from stored nodes as (id, node, parent) in preorder,
    /// kept at their ids; a slot no node names is removed.
    pub(crate) fn restore(
        label: String,
        slots: usize,
        root: Id<Node>,
        stored: Vec<(Id<Node>, Node, Id<Node>)>,
        tags: FxHashMap<Id<Node>, SmallVec<[Tag; 2]>>,
        mount: (Option<super::Mount>, Vec<(Id<Node>, u32)>),
    ) -> Tree {
        let mut tree = Self::new(Node::default());
        tree.nodes = (0..slots as u32).map(Id::new).map(Entry::removed).collect();
        tree.root = root;
        tree.label = label;
        tree.tags = tags;
        for &(id, node, _) in &stored {
            tree.nodes[id.index()] = Entry::new(node);
        }
        tree.numbering = match slots == stored.len()
            && stored
                .iter()
                .enumerate()
                .all(|(at, (id, ..))| id.index() == at)
        {
            true => Numbering::Preorder,
            false => Numbering::Kept,
        };
        for &(id, _, parent) in &stored {
            if parent != NONE {
                tree.attach(parent, id);
            }
        }
        (tree.mount, tree.mounts) = mount;
        tree.seal()
    }
}

impl TreeData {
    pub(crate) fn node(&self, id: Id<Node>) -> &Node {
        &self.nodes[id.index()].node
    }

    pub(crate) fn is_removed(&self, id: Id<Node>) -> bool {
        self.nodes[id.index()].parent == id
    }

    pub(crate) fn parent(&self, id: Id<Node>) -> Option<Id<Node>> {
        held(self.nodes[id.index()].parent).filter(|&parent| parent != id)
    }

    pub(crate) fn first_child(&self, id: Id<Node>) -> Option<Id<Node>> {
        held(self.nodes[id.index()].first_child)
    }

    pub(crate) fn last_child(&self, id: Id<Node>) -> Option<Id<Node>> {
        held(self.nodes[id.index()].last_child)
    }

    pub(crate) fn next_sibling(&self, id: Id<Node>) -> Option<Id<Node>> {
        held(self.nodes[id.index()].next_sibling)
    }

    pub(crate) fn previous_sibling(&self, id: Id<Node>) -> Option<Id<Node>> {
        held(self.nodes[id.index()].previous_sibling)
    }
}

impl<S: Stage> Tree<S>
where
    Self: Editable,
{
    pub(crate) fn node_mut(&mut self, id: Id<Node>) -> &mut Node {
        &mut self.nodes[id.index()].node
    }

    /// A node under no parent, to attach later.
    pub(crate) fn new_node(&mut self, node: Node) -> Id<Node> {
        if let Some(id) = self.free.pop() {
            self.nodes[id.index()] = Entry::new(node);
            return id;
        }
        self.nodes.push(Entry::new(node));
        Id::new(self.nodes.len() as u32 - 1)
    }

    /// Makes the slots removed so far reusable. A caller holding ids across removals calls this once it drops them.
    /// A tree frozen before keeps them empty, since edges may name them.
    pub(crate) fn recycle(&mut self) {
        let data = &mut **self;
        match data.numbering {
            Numbering::Open => data.free.append(&mut data.retired),
            _ => data.retired.clear(),
        }
    }

    pub fn append(&mut self, parent: Id<Node>, node: Node) -> Id<Node> {
        let id = self.new_node(node);
        self.attach(parent, id);
        id
    }

    /// Copies the subtree at `root` of `src`, or of this tree without `src`,
    /// under `parent`: `place(tree, parent, from, node)` appends each node.
    pub(crate) fn graft(
        &mut self,
        parent: Id<Node>,
        src: Option<&TreeData>,
        root: Id<Node>,
        mut place: impl FnMut(&mut Self, Id<Node>, Id<Node>, Node) -> Id<Node>,
    ) -> Id<Node> {
        let node = *src.unwrap_or(&**self).node(root);
        let top = place(self, parent, root, node);
        let (mut pending, mut kids) = (vec![(root, top)], Vec::new());
        while let Some((from, into)) = pending.pop() {
            let tree = src.unwrap_or(&**self);
            let mut child = tree.first_child(from);
            while let Some(c) = child {
                child = tree.next_sibling(c);
                // Copying into its own subtree, the copy's root is a child too.
                if src.is_some() || c != top {
                    kids.push((c, *tree.node(c)));
                }
            }
            for (c, node) in kids.drain(..) {
                let id = place(self, into, c, node);
                pending.push((c, id));
            }
        }
        top
    }

    /// Makes the detached `child` the last child of `parent`.
    pub(crate) fn attach(&mut self, parent: Id<Node>, child: Id<Node>) {
        let last = self.nodes[parent.index()].last_child;
        let entry = &mut self.nodes[child.index()];
        entry.parent = parent;
        entry.previous_sibling = last;
        match held(last) {
            Some(last) => self.nodes[last.index()].next_sibling = child,
            None => self.nodes[parent.index()].first_child = child,
        }
        self.nodes[parent.index()].last_child = child;
    }

    /// Puts the detached `node` before `sibling`, which has a parent.
    pub(crate) fn insert_before(&mut self, sibling: Id<Node>, node: Id<Node>) {
        let parent = self.nodes[sibling.index()].parent;
        let previous = self.nodes[sibling.index()].previous_sibling;
        let entry = &mut self.nodes[node.index()];
        entry.parent = parent;
        entry.previous_sibling = previous;
        entry.next_sibling = sibling;
        self.nodes[sibling.index()].previous_sibling = node;
        match held(previous) {
            Some(previous) => self.nodes[previous.index()].next_sibling = node,
            None => self.nodes[parent.index()].first_child = node,
        }
    }

    pub(crate) fn detach(&mut self, id: Id<Node>) {
        let entry = &self.nodes[id.index()];
        let (parent, previous, next) = (entry.parent, entry.previous_sibling, entry.next_sibling);
        if parent != NONE {
            match held(previous) {
                Some(previous) => self.nodes[previous.index()].next_sibling = next,
                None => self.nodes[parent.index()].first_child = next,
            }
            match held(next) {
                Some(next) => self.nodes[next.index()].previous_sibling = previous,
                None => self.nodes[parent.index()].last_child = previous,
            }
        }
        let entry = &mut self.nodes[id.index()];
        entry.parent = NONE;
        entry.previous_sibling = NONE;
        entry.next_sibling = NONE;
    }

    /// Detaches `id` and removes it and everything under it, tags included.
    pub(crate) fn remove_subtree(&mut self, id: Id<Node>) {
        self.detach(id);
        let mut pending = vec![id];
        while let Some(at) = pending.pop() {
            let mut child = self.first_child(at);
            while let Some(c) = child {
                pending.push(c);
                child = self.next_sibling(c);
            }
            self.tags.remove(&at);
            self.nodes[at.index()] = Entry::removed(at);
            self.retired.push(at);
        }
    }

    /// Puts the detached `replacements` where `target` was and removes it.
    pub(crate) fn replace(&mut self, target: Id<Node>, replacements: Vec<Id<Node>>) {
        let field = self.node(target).field;
        if target == self.root && replacements.len() != 1 {
            for node in replacements {
                self.remove_subtree(node);
            }
            return;
        }
        if let Some(&first) = replacements.first() {
            self.node_mut(first).field = field;
        }
        if target == self.root {
            self.root = replacements[0];
        } else {
            for node in replacements {
                self.insert_before(target, node);
            }
        }
        self.remove_subtree(target);
    }

    /// Drops removed slots and numbers the nodes in preorder.
    pub(crate) fn compact(&mut self) {
        let order: Vec<Id<Node>> = self.root().subtree().map(|c| c.index()).collect();
        let mut map = vec![NONE; self.nodes.len()];
        for (new, &old) in order.iter().enumerate() {
            map[old.index()] = Id::new(new as u32);
        }
        let remap = |id: Id<Node>| held(id).map_or(NONE, |id| map[id.index()]);
        self.nodes = order
            .iter()
            .map(|&old| {
                let e = &self.nodes[old.index()];
                Entry {
                    node: e.node,
                    parent: remap(e.parent),
                    first_child: remap(e.first_child),
                    last_child: remap(e.last_child),
                    next_sibling: remap(e.next_sibling),
                    previous_sibling: remap(e.previous_sibling),
                }
            })
            .collect();
        self.tags = std::mem::take(&mut self.tags)
            .into_iter()
            .filter_map(|(id, tags)| held(map[id.index()]).map(|id| (id, tags)))
            .collect();
        self.mounts = std::mem::take(&mut self.mounts)
            .into_iter()
            .filter_map(|(at, pos)| held(map[at.index()]).map(|at| (at, pos)))
            .collect();
        self.free.clear();
        self.retired.clear();
        self.root = Id::default();
    }
}
