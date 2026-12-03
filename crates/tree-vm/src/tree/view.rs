use super::{Building, Tree, TreeData};
use crate::base::id::Id;
use crate::tree::symbols::TreeSet;

/// One input's trees: its own tree first, then the trees mounted into it.
pub type Slot = Vec<Tree<Building>>;

#[derive(Clone, Copy)]
pub enum Trees<'a> {
    One(&'a TreeData),
    /// The slot a writing task owns, as the only trees of its set.
    Own(Id<TreeSet>, &'a [Tree<Building>]),
    Slots(&'a Layout<'a>),
    /// The slot a writing task owns at `start` in a layout whose other sets it reads.
    Mixed(&'a Layout<'a>, Id<TreeSet>, u32, &'a [Tree<Building>]),
}

/// Every slot of every tree set, numbered set by set and slot by slot.
pub struct Layout<'a> {
    slots: Vec<&'a Slot>,
    at: Vec<(u32, u32)>,
    starts: Vec<u32>,
    read: u64,
}

impl<'a> Layout<'a> {
    /// `gap` numbers a set whose slots a writer holds apart, `len` trees, without borrowing them.
    pub(crate) fn new(sets: &'a [Vec<Slot>], read: u64, gap: Option<(Id<TreeSet>, u32)>) -> Self {
        let (mut slots, mut at, mut starts) = (Vec::new(), Vec::new(), vec![0]);
        for (k, set) in sets.iter().enumerate() {
            if let Some((_, len)) = gap.filter(|(g, _)| g.index() == k) {
                at.extend((0..len).map(|_| (u32::MAX, 0)));
            }
            for slot in set {
                at.extend((0..slot.len() as u32).map(|k| (slots.len() as u32, k)));
                slots.push(slot);
            }
            starts.push(at.len() as u32);
        }
        Layout {
            slots,
            at,
            starts,
            read,
        }
    }
}

impl<'a> Trees<'a> {
    pub(crate) fn get(self, ti: Id<Tree>) -> &'a TreeData {
        match self {
            Trees::One(tree) => tree,
            Trees::Own(_, trees) => &trees[ti.index()],
            Trees::Mixed(_, _, start, trees)
                if (start..start + trees.len() as u32).contains(&ti.get()) =>
            {
                &trees[(ti.get() - start) as usize]
            }
            Trees::Slots(layout) | Trees::Mixed(layout, ..) => {
                let (slot, k) = layout.at[ti.index()];
                &layout.slots[slot as usize][k as usize]
            }
        }
    }

    pub(crate) fn set_of(self, ti: Id<Tree>) -> Id<TreeSet> {
        match self {
            Trees::One(_) => Id::new(0),
            Trees::Own(set, _) => set,
            Trees::Slots(layout) | Trees::Mixed(layout, ..) => {
                Id::new(layout.starts.partition_point(|&s| s <= ti.get()) as u32 - 1)
            }
        }
    }

    pub(crate) fn range(self, set: Id<TreeSet>) -> std::ops::Range<u32> {
        match self {
            Trees::One(_) => 0..u32::from(set.get() == 0),
            Trees::Own(own, trees) if own == set => 0..trees.len() as u32,
            Trees::Own(..) => 0..0,
            Trees::Mixed(_, own, start, trees) if own == set => start..start + trees.len() as u32,
            Trees::Slots(layout) | Trees::Mixed(layout, ..)
                if layout.read & (1 << set.get()) != 0 =>
            {
                layout.starts[set.index()]..layout.starts[set.index() + 1]
            }
            Trees::Slots(_) | Trees::Mixed(..) => 0..0,
        }
    }
}
