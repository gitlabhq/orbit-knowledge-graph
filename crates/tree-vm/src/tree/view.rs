use super::{Building, Frozen, Tree, TreeData};
use crate::base::id::Id;
use crate::tree::symbols::TreeSet;

#[derive(Clone, Copy)]
pub enum Trees<'a> {
    One(&'a TreeData),
    Sets(&'a [Part<'a>], u64),
}

#[derive(Clone, Copy)]
pub enum Part<'a> {
    Building(&'a [Tree<Building>]),
    Frozen(&'a [Tree<Frozen>]),
}

impl<'a> From<&'a [Tree<Building>]> for Part<'a> {
    fn from(trees: &'a [Tree<Building>]) -> Self {
        Part::Building(trees)
    }
}

impl<'a> From<&'a [Tree<Frozen>]> for Part<'a> {
    fn from(trees: &'a [Tree<Frozen>]) -> Self {
        Part::Frozen(trees)
    }
}

impl<'a> Part<'a> {
    pub(crate) fn len(self) -> usize {
        match self {
            Part::Building(trees) => trees.len(),
            Part::Frozen(trees) => trees.len(),
        }
    }

    fn get(self, at: usize) -> Option<&'a TreeData> {
        match self {
            Part::Building(trees) => trees.get(at).map(|t| &**t),
            Part::Frozen(trees) => trees.get(at).map(|t| &**t),
        }
    }
}

impl<'a> Trees<'a> {
    pub(crate) fn get(self, ti: Id<Tree>) -> &'a TreeData {
        match self {
            Trees::One(tree) => tree,
            Trees::Sets(sets, _) => {
                let mut at = ti.index();
                for set in sets {
                    match set.get(at) {
                        Some(tree) => return tree,
                        None => at -= set.len(),
                    }
                }
                panic!("tree index {ti} names no tree")
            }
        }
    }

    pub(crate) fn set_of(self, ti: Id<Tree>) -> Id<TreeSet> {
        match self {
            Trees::One(_) => Id::new(0),
            Trees::Sets(sets, _) => {
                let mut at = ti.index();
                for (set, trees) in sets.iter().enumerate() {
                    if at < trees.len() {
                        return Id::new(set as u32);
                    }
                    at -= trees.len();
                }
                panic!("tree index {ti} names no tree")
            }
        }
    }

    pub(crate) fn range(self, set: Id<TreeSet>) -> std::ops::Range<u32> {
        let set = set.index();
        match self {
            Trees::One(_) => 0..u32::from(set == 0),
            Trees::Sets(sets, read) if read & (1 << set) != 0 => {
                let start: usize = sets[..set].iter().map(|s| s.len()).sum();
                start as u32..(start + sets[set].len()) as u32
            }
            Trees::Sets(..) => 0..0,
        }
    }
}
