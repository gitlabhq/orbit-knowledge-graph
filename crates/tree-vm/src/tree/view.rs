use super::Tree;
use crate::base::id::Id;
use crate::tree::symbols::TreeSet;

/// A tree id is its slot's permanent id over its position in the slot.
pub(crate) const SLOT_SHIFT: u32 = 10;

pub(crate) fn tree_id(slot: u32, k: usize) -> Id<Tree> {
    Id::new(slot << SLOT_SHIFT | k as u32)
}

pub(crate) fn split(ti: Id<Tree>) -> (u32, usize) {
    (
        ti.get() >> SLOT_SHIFT,
        (ti.get() & ((1 << SLOT_SHIFT) - 1)) as usize,
    )
}

/// One input's trees, its own first and then the ones mounted into it.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Slot {
    pub(crate) set: Id<TreeSet>,
    pub(crate) trees: Vec<Tree>,
}

impl Slot {
    pub(crate) fn new(set: Id<TreeSet>, trees: Vec<Tree>) -> Self {
        Slot { set, trees }
    }
}

#[derive(Clone, Copy)]
pub enum Trees<'a> {
    One(&'a Tree),
    /// The store, with the slot a writing task holds apart; `read` masks the sets visible beyond that slot.
    Store {
        slots: &'a [Option<Slot>],
        own: Option<(u32, &'a Slot)>,
        read: u64,
    },
}

impl<'a> Trees<'a> {
    pub(crate) fn slot(self, s: u32) -> &'a Slot {
        match self {
            Trees::Store {
                own: Some((at, slot)),
                ..
            } if at == s => slot,
            Trees::Store { slots, .. } => slots[s as usize].as_ref().expect("a live slot"),
            Trees::One(_) => unreachable!("one tree has no slots"),
        }
    }

    pub(crate) fn get(self, ti: Id<Tree>) -> &'a Tree {
        match self {
            Trees::One(tree) => tree,
            Trees::Store { .. } => {
                let (s, k) = split(ti);
                &self.slot(s).trees[k]
            }
        }
    }

    /// Whether this view sees a set's slots.
    pub(crate) fn reads(self, set: Id<TreeSet>) -> bool {
        match self {
            Trees::Store {
                own: Some((_, slot)),
                ..
            } if slot.set == set => true,
            Trees::Store { read, .. } => read & (1 << set.get()) != 0,
            Trees::One(_) => false,
        }
    }

    /// The slots of a set this view sees: a writer sees only its own slot of its own set.
    pub(crate) fn members(self, set: Id<TreeSet>) -> Vec<u32> {
        match self {
            Trees::Store {
                own: Some((at, slot)),
                ..
            } if slot.set == set => vec![at],
            Trees::Store { slots, read, .. } if read & (1 << set.get()) != 0 => (0..slots.len())
                .filter(|&s| slots[s].as_ref().is_some_and(|slot| slot.set == set))
                .map(|s| s as u32)
                .collect(),
            _ => Vec::new(),
        }
    }
}
