#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct EdgeKind(pub u16);

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct Edge {
    pub from_tree: crate::base::id::Id<crate::tree::Tree>,
    pub from_node: crate::base::id::Id<crate::tree::NodeSpec>,
    pub to_tree: crate::base::id::Id<crate::tree::Tree>,
    pub to_node: crate::base::id::Id<crate::tree::NodeSpec>,
    pub kind: EdgeKind,
    pub attrs: [u32; EDGE_ATTRIBUTES],
}

pub const EDGE_ATTRIBUTES: usize = 4;

#[derive(Clone, Debug)]
pub struct EdgeAttribute {
    pub name: String,
    pub node: bool,
}

impl Edge {
    pub fn new(
        from_tree: crate::base::id::Id<crate::tree::Tree>,
        from_node: crate::base::id::Id<crate::tree::NodeSpec>,
        to_tree: crate::base::id::Id<crate::tree::Tree>,
        to_node: crate::base::id::Id<crate::tree::NodeSpec>,
        kind: EdgeKind,
    ) -> Self {
        Self {
            from_tree,
            from_node,
            to_tree,
            to_node,
            kind,
            attrs: [0; EDGE_ATTRIBUTES],
        }
    }

    pub fn attr(&self, slot: usize) -> Option<u32> {
        self.attrs[slot].checked_sub(1)
    }

    pub fn with_attr(mut self, slot: usize, value: u32) -> Self {
        self.attrs[slot] = value + 1;
        self
    }
    pub fn from_fi(&self) -> usize {
        self.from_tree.index()
    }
    pub fn to_fi(&self) -> usize {
        self.to_tree.index()
    }
    pub fn from_loc(&self) -> crate::tree::value::Loc {
        crate::tree::value::Loc {
            ti: self.from_tree,
            node: self.from_node,
        }
    }
    pub fn to_loc(&self) -> crate::tree::value::Loc {
        crate::tree::value::Loc {
            ti: self.to_tree,
            node: self.to_node,
        }
    }
}
