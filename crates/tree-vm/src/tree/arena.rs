use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use super::{Building, Editable, NodeSpec, Numbering, Tag, Tree, TreeData};
use crate::base::id::Id;
use crate::base::state::Stage;

pub(crate) const NONE: Id<NodeSpec> = Id::new(u32::MAX);

#[derive(Clone)]
pub(crate) struct Entry {
    node: NodeSpec,
    parent: Id<NodeSpec>,
    first_child: Id<NodeSpec>,
    last_child: Id<NodeSpec>,
    next_sibling: Id<NodeSpec>,
    previous_sibling: Id<NodeSpec>,
}

impl Entry {
    fn new(node: NodeSpec) -> Self {
        Self {
            node,
            parent: NONE,
            first_child: NONE,
            last_child: NONE,
            next_sibling: NONE,
            previous_sibling: NONE,
        }
    }

    fn removed(id: Id<NodeSpec>) -> Self {
        Self {
            parent: id,
            ..Self::new(NodeSpec::default())
        }
    }
}

fn held(id: Id<NodeSpec>) -> Option<Id<NodeSpec>> {
    (id != NONE).then_some(id)
}

impl Tree<Building> {
    pub fn with_capacity(capacity: usize, root_node: NodeSpec) -> Self {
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

    pub fn new(root_node: NodeSpec) -> Self {
        Self::with_capacity(1, root_node)
    }

    pub fn for_source(capacity: usize, root_node: NodeSpec, label: &str, source: &str) -> Self {
        let mut tree = Self::with_capacity(capacity, root_node);
        tree.label = label.to_string();
        tree.source = std::sync::Arc::from(source);
        tree
    }

    pub(crate) fn restore(
        label: String,
        slots: usize,
        root: Id<NodeSpec>,
        stored: Vec<(Id<NodeSpec>, NodeSpec, Id<NodeSpec>)>,
        tags: FxHashMap<Id<NodeSpec>, SmallVec<[Tag; 2]>>,
        mount: (Option<super::Mount>, Vec<(Id<NodeSpec>, u32)>),
    ) -> Tree {
        let mut tree = Self::new(NodeSpec::default());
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
    pub(crate) fn node(&self, id: Id<NodeSpec>) -> &NodeSpec {
        &self.nodes[id.index()].node
    }

    pub(crate) fn is_removed(&self, id: Id<NodeSpec>) -> bool {
        self.nodes[id.index()].parent == id
    }

    pub(crate) fn parent(&self, id: Id<NodeSpec>) -> Option<Id<NodeSpec>> {
        held(self.nodes[id.index()].parent).filter(|&parent| parent != id)
    }

    pub(crate) fn first_child(&self, id: Id<NodeSpec>) -> Option<Id<NodeSpec>> {
        held(self.nodes[id.index()].first_child)
    }

    pub(crate) fn last_child(&self, id: Id<NodeSpec>) -> Option<Id<NodeSpec>> {
        held(self.nodes[id.index()].last_child)
    }

    pub(crate) fn next_sibling(&self, id: Id<NodeSpec>) -> Option<Id<NodeSpec>> {
        held(self.nodes[id.index()].next_sibling)
    }

    pub(crate) fn previous_sibling(&self, id: Id<NodeSpec>) -> Option<Id<NodeSpec>> {
        held(self.nodes[id.index()].previous_sibling)
    }
}

impl<S: Stage> Tree<S>
where
    Self: Editable,
{
    pub(crate) fn node_mut(&mut self, id: Id<NodeSpec>) -> &mut NodeSpec {
        &mut self.nodes[id.index()].node
    }

    pub(crate) fn new_node(&mut self, node: NodeSpec) -> Id<NodeSpec> {
        if let Some(id) = self.free.pop() {
            self.nodes[id.index()] = Entry::new(node);
            return id;
        }
        self.nodes.push(Entry::new(node));
        Id::new(self.nodes.len() as u32 - 1)
    }

    pub(crate) fn recycle(&mut self) {
        let data = &mut **self;
        match data.numbering {
            Numbering::Open => data.free.append(&mut data.retired),
            _ => data.retired.clear(),
        }
    }

    pub fn append(&mut self, parent: Id<NodeSpec>, node: NodeSpec) -> Id<NodeSpec> {
        let id = self.new_node(node);
        self.attach(parent, id);
        id
    }

    pub(crate) fn graft(
        &mut self,
        parent: Id<NodeSpec>,
        src: Option<&TreeData>,
        root: Id<NodeSpec>,
        mut place: impl FnMut(&mut Self, Id<NodeSpec>, Id<NodeSpec>, NodeSpec) -> Id<NodeSpec>,
    ) -> Id<NodeSpec> {
        let node = *src.unwrap_or(&**self).node(root);
        let top = place(self, parent, root, node);
        let (mut pending, mut kids) = (vec![(root, top)], Vec::new());
        while let Some((from, into)) = pending.pop() {
            let tree = src.unwrap_or(&**self);
            let mut child = tree.first_child(from);
            while let Some(c) = child {
                child = tree.next_sibling(c);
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

    pub(crate) fn attach(&mut self, parent: Id<NodeSpec>, child: Id<NodeSpec>) {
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

    pub(crate) fn insert_before(&mut self, sibling: Id<NodeSpec>, node: Id<NodeSpec>) {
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

    pub(crate) fn detach(&mut self, id: Id<NodeSpec>) {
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

    pub(crate) fn remove_subtree(&mut self, id: Id<NodeSpec>) {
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

    pub(crate) fn replace(&mut self, target: Id<NodeSpec>, replacements: Vec<Id<NodeSpec>>) {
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

    pub(crate) fn compact(&mut self) {
        let order: Vec<Id<NodeSpec>> = self.root().subtree().map(|c| c.index()).collect();
        let mut map = vec![NONE; self.nodes.len()];
        for (new, &old) in order.iter().enumerate() {
            map[old.index()] = Id::new(new as u32);
        }
        let remap = |id: Id<NodeSpec>| held(id).map_or(NONE, |id| map[id.index()]);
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
