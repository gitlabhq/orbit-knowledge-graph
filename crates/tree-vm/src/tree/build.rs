use crate::base::id::Id;
use crate::tree::{Building, NodeSpec, Tree};

pub struct TreeBuilder(pub(crate) Tree<Building>);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct NodeRef(pub(crate) Id<NodeSpec>);

impl TreeBuilder {
    pub fn new(capacity: usize, root: NodeSpec, name: &str, source: &str) -> Self {
        TreeBuilder(Tree::for_source(capacity, root, name, source))
    }

    /// Names the grammar whose rules the tree runs, when it differs from the key it was built with.
    pub fn grammar(&mut self, grammar: &str) {
        self.0.grammar = grammar.to_string();
    }

    pub fn root(&self) -> NodeRef {
        NodeRef(self.0.root)
    }

    pub fn node(&mut self, parent: NodeRef, spec: NodeSpec) -> NodeRef {
        NodeRef(self.0.append(parent.0, spec))
    }

    pub fn tag(&mut self, node: NodeRef, key: u32, val: u32) {
        self.0.set_tag(node.0, key, val);
    }

    pub fn view(&self) -> crate::tree::Node<'_> {
        self.0.root()
    }

    pub fn node_count(&self) -> u32 {
        self.0.node_count()
    }

    pub fn is_empty(&self) -> bool {
        self.node_count() == 0
    }
}
