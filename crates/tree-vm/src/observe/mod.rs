#[cfg(feature = "profile")]
pub(crate) mod profile;
#[cfg(feature = "profile")]
pub(crate) mod sink;
#[cfg(feature = "profile")]
pub(crate) mod trace;

use crate::base::id::Id;
use crate::program::Key;
use crate::program::Phase;
use crate::program::host::Entry;
use crate::program::host::Kind;
use crate::program::image::Image;
use crate::program::{Cases, Match};
use crate::sentinel::Killed;
use crate::tree::value::Vals;
use crate::tree::{Edge, Tree};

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

#[cfg(not(feature = "profile"))]
pub(crate) type Active = ();
#[cfg(feature = "profile")]
pub(crate) type Active = (
    crate::observe::profile::Profile,
    crate::observe::trace::Trace,
);

#[cfg(not(feature = "profile"))]
pub(crate) fn active(group: &'static str) -> Active {
    let _ = group;
}

#[cfg(feature = "profile")]
pub(crate) fn active(group: &'static str) -> Active {
    (
        crate::observe::profile::Profile::new(group),
        crate::observe::trace::Trace::from_env(),
    )
}

#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) struct Site<'a> {
    pub image: &'a Image,
    pub phase: &'a Phase,
}

#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) struct Cached<'a> {
    pub vals: &'a Vals,
    pub deps: u64,
    pub stamp: u64,
    pub within: &'a Option<(u64, Vec<Key>)>,
    pub capped: bool,
    pub size: usize,
}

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
    },
    FiringStart {
        site: Site<'a>,
        label: &'a str,
        node: crate::base::id::Id<crate::tree::NodeSpec>,
    },
    FiringEnd,
    Open(Id<Entry>),
    Close(Id<Entry>),
    Native {
        site: Site<'a>,
        id: Id<Entry>,
        kind: Kind,
        args: &'a [Vals],
        found: &'a Vals,
    },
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
    Miss {
        site: Site<'a>,
        key: &'a Key,
    },
    Rerun {
        site: Site<'a>,
        key: &'a Key,
        found: &'a Vals,
    },
    Capped {
        site: Site<'a>,
        key: &'a Key,
    },
    Stored {
        site: Site<'a>,
        key: &'a Key,
        memo: Cached<'a>,
    },
    Discarded {
        site: Site<'a>,
        key: &'a Key,
        found: &'a Vals,
    },
    RuleOpen(&'a Match),
    RuleClose {
        rule: &'a Match,
        fired: bool,
    },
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
    Select {
        index: crate::base::id::Id<crate::program::expr::IndexSpec>,
        scanned: u32,
        matched: u32,
    },
    Emit(&'a Edge),
    Transition(&'a Transition),
    Checkpoint(Mark<'a>),
    Vm(Vm<'a>),
    Killed(&'a Killed),
}

#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) enum Vm<'a> {
    Enter {
        phase: &'a str,
        round: Option<usize>,
        tree: &'a str,
    },
    Exit {
        outcome: Outcome,
        steps: u64,
        calls: u64,
        hits: u64,
        misses: u64,
        memo_entries: u64,
    },
}

#[derive(Clone, Copy, Default)]
pub(crate) struct VmCounts {
    pub steps: u64,
    pub calls: u64,
    pub hits: u64,
    pub misses: u64,
    pub memo_entries: u64,
}

impl VmCounts {
    pub(crate) fn exit(self, outcome: Outcome) -> Vm<'static> {
        Vm::Exit {
            outcome,
            steps: self.steps,
            calls: self.calls,
            hits: self.hits,
            misses: self.misses,
            memo_entries: self.memo_entries,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Done,
    Killed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transition {
    pub machine: &'static str,
    pub of: String,
    pub at: Option<usize>,
    pub from: &'static str,
    pub to: &'static str,
}

impl std::fmt::Display for Transition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let of = match self.of.is_empty() {
            true => String::new(),
            false => format!(" {}", self.of),
        };
        let from = match self.from.is_empty() {
            true => String::new(),
            false => format!("{} ", self.from),
        };
        write!(f, "{}{of}: {from}-> {}", self.machine, self.to)?;
        match self.at {
            Some(at) => write!(f, " @{at}"),
            None => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub struct Mark<'a> {
    pub machine: &'static str,
    pub of: &'a str,
    pub at: usize,
    pub dirty: &'a [Id<Tree>],
    pub edges: &'a [Edge],
}
