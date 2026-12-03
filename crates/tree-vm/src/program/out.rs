use crate::base::id::Id;
use crate::tree::value::{Loc, Val};

pub const WHOLE: u32 = u32::MAX;

#[derive(Clone)]
pub struct Row {
    pub(crate) shape: Id<crate::program::RowShape>,
    pub at: Loc,
    pub values: Box<[Option<Val>]>,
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
