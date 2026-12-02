use crate::Id;
use crate::tree::Node;

pub struct Tag {
    pub at: Id<Node>,
    pub key: u32,
    pub on: u16,
    pub val: u32,
}

pub enum Edit {
    Tag(Tag),
    Build {
        template: u16,
        at: Id<Node>,
        syms: Vec<Option<u32>>,
    },
    Parse {
        at: Id<Node>,
        frontend: u32,
    },
}
