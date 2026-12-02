use crate::base::id::Id;
use crate::base::state::Writes;
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::{Building, Edge};

pub const WHOLE: u32 = u32::MAX;

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Row {
    pub(crate) shape: Id<crate::program::RowShape>,
    pub at: Loc,
    pub values: Box<[Option<Val>]>,
}

#[derive(Default)]
pub struct Out {
    pub edges: Vec<Edge>,
    pub rows: Vec<Row>,
    pub counters: crate::program::counters::Counters,
    pub(crate) writes: Writes<Building>,
}

impl Out {
    pub fn extend(&mut self, from: Out) {
        self.edges.extend(from.edges);
        self.rows.extend(from.rows);
        self.counters.add(&from.counters);
    }
}

impl Row {
    pub fn new(shape: u32, at: Loc, values: Box<[Option<Val>]>) -> Self {
        Row {
            shape: Id::new(shape),
            at,
            values,
        }
    }

    pub fn shape(&self) -> usize {
        self.shape.index()
    }
}
