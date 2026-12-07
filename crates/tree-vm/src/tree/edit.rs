use crate::base::id::Id;
use crate::tree::NodeSpec;

pub struct Tag {
    pub at: Id<NodeSpec>,
    pub key: u32,
    pub on: u16,
    pub val: u32,
}

pub enum Edit {
    Tag(Tag),
    Build {
        template: u16,
        at: Id<NodeSpec>,
        syms: Vec<Option<u32>>,
        nodes: Vec<Vec<Id<NodeSpec>>>,
    },
    Parse {
        at: Id<NodeSpec>,
        frontend: u32,
    },
}
