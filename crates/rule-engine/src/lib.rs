mod builder;
mod checkpoint;
mod compile;
mod config;
mod counters;
pub mod dir;
mod drive;
pub mod edge;
pub mod error;
mod expr;
mod graph;
mod host;
mod id;
pub mod intern;
pub mod machine;
mod macros;
pub mod modules;
pub(crate) mod observe;
pub mod pattern;
#[cfg(feature = "profile")]
pub mod profile;
mod program;
mod read;
mod rules;
mod run;
pub mod sentinel;
pub mod session;
#[cfg(feature = "profile")]
mod sink;
pub mod spec;
pub mod state;
mod syntax;
#[cfg(feature = "profile")]
mod trace;
pub mod tree;
mod vm;
mod walk;

use smallvec::SmallVec;

pub use builder::{Engine, EngineBuilder, Frontend, Input, PipelineSource, Settings, Source};
pub use checkpoint::Checkpoint;
pub use config::{Config, Keep, Position};
pub use counters::{Counters, Counts};
pub use drive::{GroupRun, InputRun};
pub use error::Error;
pub use graph::Graph;
pub use host::{Arg, Call, Cx, Entry, Function, Kind, Module, SETS};
pub use id::Id;
pub use machine::Transition;
pub use program::{Def, RowShape, TreeSets};
use program::{Phase, Pipeline};
pub use run::{Edit, GroupIds, Out, Row, Tag, WHOLE};
use run::{Indexed, Run};
use run::{Key, MAX_FIXPOINT_ROUNDS, Memo, Reading, SLOTS};
use walk::run_phase;

pub use crate::tree::{Cursor, Tree, Trees};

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
    pub ti: Id<tree::Tree>,
    pub node: Id<tree::Node>,
}

impl Loc {
    pub fn new(ti: usize, node: Id<tree::Node>) -> Self {
        Self {
            ti: Id::new(u32::try_from(ti).expect("tree index exceeds u32")),
            node,
        }
    }
}

impl From<crate::tree::Cursor<'_>> for Loc {
    fn from(c: crate::tree::Cursor<'_>) -> Self {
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
    /// A list of values as one value, by its id in `Symbols::lists`.
    List(u32),
    Opaque,
}

pub type Vals = SmallVec<[Val; 2]>;

impl Val {
    pub fn loc(self) -> Option<Loc> {
        match self {
            Val::Node(loc) | Val::Type(loc) => Some(loc),
            _ => None,
        }
    }
}

/// Distinct values in first-seen order; past a few it keeps a hash set, so
/// building a large set stays linear.
#[derive(Default)]
pub struct Distinct {
    vals: Vals,
    seen: Option<rustc_hash::FxHashSet<Val>>,
}

impl Distinct {
    /// Starts from `vals`, which must hold no repeats.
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

pub fn truthy(vals: &[Val]) -> bool {
    vals.iter().any(|v| *v != Val::Bool(false))
}

pub fn of(locs: impl IntoIterator<Item = impl Into<Loc>>) -> Vals {
    locs.into_iter().map(|l| Val::Node(l.into())).collect()
}

pub fn yes(ok: bool) -> Vals {
    SmallVec::from_elem(Val::Bool(ok), 1)
}

pub fn one(val: Val) -> Vals {
    SmallVec::from_elem(val, 1)
}
