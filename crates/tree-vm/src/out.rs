use crate::state::Writes;
use crate::tree::{Building, Edge};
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
