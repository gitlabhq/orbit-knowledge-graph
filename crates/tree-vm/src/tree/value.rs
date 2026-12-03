use smallvec::SmallVec;

use crate::base::id::Id;
use crate::tree;

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct Loc {
    pub(crate) ti: Id<tree::Tree>,
    pub(crate) node: Id<tree::NodeSpec>,
}

impl Loc {
    pub fn new(ti: usize, node: Id<tree::NodeSpec>) -> Self {
        Self {
            ti: Id::new(u32::try_from(ti).expect("tree index exceeds u32")),
            node,
        }
    }
}

impl From<crate::tree::Node<'_>> for Loc {
    fn from(c: crate::tree::Node<'_>) -> Self {
        Self {
            ti: c.ti(),
            node: c.index(),
        }
    }
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum Val {
    Node(Loc),
    Type(Loc),
    Sym(u32),
    Kind(u16),
    Bool(bool),
    List(u32),
    /// A key to values map: an interned flat list of (key sym, value) pairs, sorted by key.
    Map(u32),
    Opaque,
}

pub type Vals = SmallVec<[Val; 2]>;

impl Val {
    pub fn of(locs: impl IntoIterator<Item = impl Into<Loc>>) -> Vals {
        locs.into_iter().map(|l| Val::Node(l.into())).collect()
    }

    pub fn one(self) -> Vals {
        SmallVec::from_elem(self, 1)
    }

    pub fn yes(ok: bool) -> Vals {
        Val::Bool(ok).one()
    }

    pub fn truthy(vals: &[Val]) -> bool {
        vals.iter().any(|v| *v != Val::Bool(false))
    }

    pub fn loc(self) -> Option<Loc> {
        match self {
            Val::Node(loc) | Val::Type(loc) => Some(loc),
            _ => None,
        }
    }
}

#[derive(Default)]
pub struct Distinct {
    vals: Vals,
    seen: Option<rustc_hash::FxHashSet<Val>>,
}

impl Distinct {
    pub fn of(vals: Vals) -> Self {
        let mut d = Self { vals, seen: None };
        d.index();
        d
    }

    pub fn push(&mut self, v: Val) {
        let new = match &mut self.seen {
            Some(seen) => seen.insert(v),
            None => !self.vals.contains(&v),
        };
        if new {
            self.vals.push(v);
            self.index();
        }
    }

    pub fn contains(&self, v: &Val) -> bool {
        match &self.seen {
            Some(seen) => seen.contains(v),
            None => self.vals.contains(v),
        }
    }

    pub fn into_vals(self) -> Vals {
        self.vals
    }

    fn index(&mut self) {
        if self.seen.is_none() && self.vals.len() > 16 {
            self.seen = Some(self.vals.iter().copied().collect());
        }
    }
}

impl Extend<Val> for Distinct {
    fn extend<I: IntoIterator<Item = Val>>(&mut self, vals: I) {
        vals.into_iter().for_each(|v| self.push(v));
    }
}

impl FromIterator<Val> for Distinct {
    fn from_iter<I: IntoIterator<Item = Val>>(vals: I) -> Self {
        let mut d = Self::default();
        d.extend(vals);
        d
    }
}
