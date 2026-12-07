#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned<V> {
    pub value: Option<V>,
    pub revision: Revision,
}

pub enum WriteOutcome {
    Written(Revision),
    Conflict,
}

pub enum DeleteOutcome {
    Deleted,
    Conflict,
}

impl<V> Versioned<V> {
    pub fn absent() -> Self {
        Self {
            value: None,
            revision: Revision(0),
        }
    }
}
