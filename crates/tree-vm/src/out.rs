use crate::state::Writes;
use crate::tree::{Building, Edge, Node};
use crate::{Id, Loc, Val};

pub const WHOLE: u32 = u32::MAX;

#[derive(Clone)]
pub struct Row {
    pub shape: Id<crate::RowShape>,
    pub at: Loc,
    pub values: Box<[Option<Val>]>,
}

#[derive(Default)]
pub struct Out {
    pub edges: Vec<Edge>,
    pub rows: Vec<Row>,
    pub counters: crate::Counters,
    pub(super) writes: Writes<Building>,
}

impl Out {
    pub fn extend(&mut self, from: Out) {
        self.edges.extend(from.edges);
        self.rows.extend(from.rows);
        self.counters.add(&from.counters);
    }
}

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
