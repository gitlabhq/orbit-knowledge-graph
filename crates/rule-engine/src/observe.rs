//! The events of the rule evaluator and the driver, and the observer that
//! takes them. The default build observes with `()`, so every hook compiles
//! away; the `profile` feature observes with the profiler (`CGI_PROFILE`) and
//! the trace (`CGI_TRACE`).

use rustc_hash::FxHashSet;

use super::program::{Cases, Match};
use super::run::Table;
use super::{Engine, Entry, Id, Key, Kind, Memo, Phase, Vals};
use crate::tree::{Edge, Piece};

pub(crate) trait Observer: Sync {
    fn on(&self, e: Event<'_>) {
        let _ = e;
    }
}

impl Observer for () {}

impl<A: Observer, B: Observer> Observer for (A, B) {
    fn on(&self, e: Event<'_>) {
        self.0.on(e);
        self.1.on(e);
    }
}

/// The observer this build runs with.
#[cfg(not(feature = "profile"))]
pub(crate) type Active = ();
#[cfg(feature = "profile")]
pub(crate) type Active = (super::profile::Profile, super::trace::Trace);

#[cfg(not(feature = "profile"))]
pub(crate) fn active() -> Active {}

#[cfg(feature = "profile")]
pub(crate) fn active() -> Active {
    (
        super::profile::Profile::from_env(),
        super::trace::Trace::from_env(),
    )
}

/// The engine and phase of the run an event comes from, to name its functions.
#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) struct Site<'a> {
    pub engine: &'a Engine,
    pub phase: &'a Phase,
}

/// A run's events come between its `RunStart` and `RunEnd`, on one thread.
#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) enum Event<'a> {
    RunStart,
    RunEnd {
        site: Site<'a>,
        label: &'a str,
        memo: &'a Table,
    },
    /// The evaluator starts firing the cases of node `node` in the tree `label`.
    FiringStart {
        site: Site<'a>,
        label: &'a str,
        node: crate::Id<crate::tree::Node>,
    },
    FiringEnd,
    /// A call the evaluator computes, a definition's or a module function's, starts.
    Open(Id<Entry>),
    Close {
        id: Id<Entry>,
        reruns: u32,
    },
    /// An inline or effect module function returned `found`.
    Native {
        site: Site<'a>,
        id: Id<Entry>,
        kind: Kind,
        args: &'a [Vals],
        found: &'a Vals,
    },
    /// A call reached a call of the same key still running.
    Busy {
        site: Site<'a>,
        key: &'a Key,
        partial: &'a Vals,
    },
    Hit {
        site: Site<'a>,
        key: &'a Key,
        vals: &'a Vals,
        deps: u64,
        stamp: u64,
    },
    Stale(Id<Entry>),
    Miss {
        site: Site<'a>,
        key: &'a Key,
    },
    /// A cycle head's value grew, so its body runs again.
    Rerun {
        site: Site<'a>,
        key: &'a Key,
        found: &'a Vals,
    },
    Stored {
        site: Site<'a>,
        key: &'a Key,
        memo: &'a Memo,
    },
    /// A result dropped because its call wrote the tree.
    Discarded {
        site: Site<'a>,
        key: &'a Key,
        found: &'a Vals,
    },
    Swept(Id<Entry>),
    /// One attempt of a case with a pattern starts; `RuleClose` ends it.
    RuleOpen(&'a Match),
    RuleClose {
        rule: &'a Match,
        fired: bool,
    },
    /// Whether case `at` of `list` matched its node.
    Case {
        cases: &'a Cases,
        list: &'a [u16],
        at: usize,
        matched: bool,
    },
    Guard {
        at: usize,
        holds: &'a Vals,
    },
    Value {
        cases: &'a Cases,
        list: &'a [u16],
        at: usize,
        found: &'a Vals,
    },
    /// A module looked up `key` in declared index `index`.
    Lookup {
        index: crate::Id<crate::expr::IndexSpec>,
        key: u32,
        found: bool,
    },
    Emit(&'a Edge),
    PhaseStart,
    PhaseEnd(&'a str),
    TreeStart,
    /// A phase is done with a tree, which has `nodes` nodes after it.
    TreeEnd {
        phase: &'a str,
        label: &'a str,
        nodes: u32,
    },
    RoundStart,
    /// Round `at` of a shared phase walked `trees` and found `now`, against the last round's `before`.
    RoundEnd {
        phase: &'a str,
        at: usize,
        trees: usize,
        now: &'a FxHashSet<Edge>,
        before: &'a FxHashSet<Edge>,
    },
    /// An index piece or tree set directory starts building.
    BuildStart,
    PieceEnd {
        index: &'a str,
        piece: &'a Piece,
    },
    SetIndexEnd {
        index: &'a str,
        keys: usize,
    },
}
