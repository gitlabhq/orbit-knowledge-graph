use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use super::{Building, Editable, Node, Tag, Tree, TreeData};
use crate::state::Stage;

pub(crate) const NONE: u32 = u32::MAX;

#[derive(Clone)]
pub(crate) struct Entry {
    node: Node,
    parent: u32,
    first_child: u32,
    last_child: u32,
    next_sibling: u32,
    previous_sibling: u32,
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

    fn removed(id: u32) -> Self {
        Self {
            parent: id,
            ..Self::new(Node::default())
        }
    }
}

fn link(id: u32) -> Option<u32> {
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
            root: 0,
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

    /// A parsed file's tree: its root over `source`, labelled with its path.
    pub fn for_source(capacity: usize, root_node: Node, label: &str, source: &str) -> Self {
        let mut tree = Self::with_capacity(capacity, root_node);
        tree.label = label.to_string();
        tree.source = std::sync::Arc::from(source);
        tree
    }

    /// A frozen tree from stored nodes as (id, node, parent), kept at their
    /// ids; a slot no node names is removed.
    pub(crate) fn restore(
        label: String,
        slots: usize,
        root: u32,
        stored: Vec<(u32, Node, u32)>,
        tags: FxHashMap<u32, SmallVec<[Tag; 2]>>,
        mount: (Option<super::Mount>, Vec<(u32, u32)>),
    ) -> Tree {
        let mut tree = Self::new(Node::default());
        tree.nodes = (0..slots as u32).map(Entry::removed).collect();
        tree.root = root;
        tree.label = label;
        tree.tags = tags;
        for &(id, node, _) in &stored {
            tree.nodes[id as usize] = Entry::new(node);
        }
        tree.free = (0..slots as u32)
            .filter(|&id| tree.is_removed(id))
            .collect();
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
    pub(crate) fn node(&self, id: u32) -> &Node {
        &self.nodes[id as usize].node
    }

    pub(crate) fn is_removed(&self, id: u32) -> bool {
        self.nodes[id as usize].parent == id
    }

    pub(crate) fn parent(&self, id: u32) -> Option<u32> {
        link(self.nodes[id as usize].parent).filter(|&parent| parent != id)
    }

    pub(crate) fn first_child(&self, id: u32) -> Option<u32> {
        link(self.nodes[id as usize].first_child)
    }

    pub(crate) fn last_child(&self, id: u32) -> Option<u32> {
        link(self.nodes[id as usize].last_child)
    }

    pub(crate) fn next_sibling(&self, id: u32) -> Option<u32> {
        link(self.nodes[id as usize].next_sibling)
    }

    pub(crate) fn previous_sibling(&self, id: u32) -> Option<u32> {
        link(self.nodes[id as usize].previous_sibling)
    }
}

impl<S: Stage> Tree<S>
where
    Self: Editable,
{
    pub(crate) fn node_mut(&mut self, id: u32) -> &mut Node {
        &mut self.nodes[id as usize].node
    }

    /// A node under no parent, to attach later.
    pub(crate) fn new_node(&mut self, node: Node) -> u32 {
        if let Some(id) = self.free.pop() {
            self.nodes[id as usize] = Entry::new(node);
            return id;
        }
        self.nodes.push(Entry::new(node));
        self.nodes.len() as u32 - 1
    }

    /// Makes the slots removed so far reusable. A caller holding ids across removals calls this once it drops them.
    pub(crate) fn recycle(&mut self) {
        let data = &mut **self;
        data.free.append(&mut data.retired);
    }

    pub fn append(&mut self, parent: u32, node: Node) -> u32 {
        let id = self.new_node(node);
        self.attach(parent, id);
        id
    }

    /// Copies the subtree at `root` of `src`, or of this tree without `src`,
    /// under `parent`: `place(tree, parent, from, node)` appends each node.
    pub(crate) fn graft(
        &mut self,
        parent: u32,
        src: Option<&TreeData>,
        root: u32,
        mut place: impl FnMut(&mut Self, u32, u32, Node) -> u32,
    ) -> u32 {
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
    pub(crate) fn attach(&mut self, parent: u32, child: u32) {
        let last = self.nodes[parent as usize].last_child;
        let entry = &mut self.nodes[child as usize];
        entry.parent = parent;
        entry.previous_sibling = last;
        match link(last) {
            Some(last) => self.nodes[last as usize].next_sibling = child,
            None => self.nodes[parent as usize].first_child = child,
        }
        self.nodes[parent as usize].last_child = child;
    }

    /// Puts the detached `node` before `sibling`, which has a parent.
    pub(crate) fn insert_before(&mut self, sibling: u32, node: u32) {
        let parent = self.nodes[sibling as usize].parent;
        let previous = self.nodes[sibling as usize].previous_sibling;
        let entry = &mut self.nodes[node as usize];
        entry.parent = parent;
        entry.previous_sibling = previous;
        entry.next_sibling = sibling;
        self.nodes[sibling as usize].previous_sibling = node;
        match link(previous) {
            Some(previous) => self.nodes[previous as usize].next_sibling = node,
            None => self.nodes[parent as usize].first_child = node,
        }
    }

    pub(crate) fn detach(&mut self, id: u32) {
        let entry = &self.nodes[id as usize];
        let (parent, previous, next) = (entry.parent, entry.previous_sibling, entry.next_sibling);
        if parent != NONE {
            match link(previous) {
                Some(previous) => self.nodes[previous as usize].next_sibling = next,
                None => self.nodes[parent as usize].first_child = next,
            }
            match link(next) {
                Some(next) => self.nodes[next as usize].previous_sibling = previous,
                None => self.nodes[parent as usize].last_child = previous,
            }
        }
        let entry = &mut self.nodes[id as usize];
        entry.parent = NONE;
        entry.previous_sibling = NONE;
        entry.next_sibling = NONE;
    }

    /// Detaches `id` and removes it and everything under it, tags included.
    pub(crate) fn remove_subtree(&mut self, id: u32) {
        self.detach(id);
        let mut pending = vec![id];
        while let Some(at) = pending.pop() {
            let mut child = self.first_child(at);
            while let Some(c) = child {
                pending.push(c);
                child = self.next_sibling(c);
            }
            self.tags.remove(&at);
            self.nodes[at as usize] = Entry::removed(at);
            self.retired.push(at);
        }
    }

    /// Puts the detached `replacements` where `target` was and removes it.
    pub(crate) fn replace(&mut self, target: u32, replacements: Vec<u32>) {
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
        let order: Vec<u32> = self.root().subtree().map(|c| c.index()).collect();
        let mut map = vec![NONE; self.nodes.len()];
        for (new, &old) in order.iter().enumerate() {
            map[old as usize] = new as u32;
        }
        let remap = |id: u32| link(id).map_or(NONE, |id| map[id as usize]);
        self.nodes = order
            .iter()
            .map(|&old| {
                let e = &self.nodes[old as usize];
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
            .filter_map(|(id, tags)| link(map[id as usize]).map(|id| (id, tags)))
            .collect();
        self.mounts = std::mem::take(&mut self.mounts)
            .into_iter()
            .filter_map(|(at, pos)| link(map[at as usize]).map(|at| (at, pos)))
            .collect();
        self.free.clear();
        self.retired.clear();
        self.root = 0;
    }
}
