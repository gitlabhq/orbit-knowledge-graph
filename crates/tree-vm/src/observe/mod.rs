#[cfg(feature = "profile")]
mod profile;
#[cfg(feature = "profile")]
mod tsv;

#[cfg(feature = "profile")]
pub(crate) use tsv::SET_MAP_BYTES;
#[cfg(feature = "profile")]
pub use tsv::Tsv;

use std::sync::Arc;

use crate::program::Labels;
use crate::sentinel::Stop;
#[cfg(feature = "profile")]
use crate::{
    base::id::Id,
    program::{Key, expr::IndexSpec, host::Entry, host::Kind},
    tree::{Edge, NodeSpec, value::Vals},
};

pub trait Observer: Send + Sync {
    fn on(&self, group: &str, e: Event<'_>) {
        let _ = (group, e);
    }
}

impl Observer for () {}

pub(crate) struct Observed {
    pub(crate) group: Box<str>,
    pub(crate) observer: Arc<dyn Observer>,
}

impl Observed {
    pub(crate) fn on(&self, e: Event<'_>) {
        self.observer.on(&self.group, e);
    }

    pub(crate) fn span<T>(&self, what: impl std::fmt::Display, f: impl FnOnce() -> T) -> T {
        #[cfg(feature = "profile")]
        let what = what.to_string();
        #[cfg(feature = "profile")]
        self.on(Event::Engine {
            what: &what,
            begin: true,
        });
        #[cfg(not(feature = "profile"))]
        let _ = what;
        let out = f();
        #[cfg(feature = "profile")]
        self.on(Event::Engine {
            what: &what,
            begin: false,
        });
        out
    }
}

#[derive(Clone, Copy)]
pub enum Event<'a> {
    Run {
        labels: &'a Arc<Labels>,
        phase: &'a str,
        tree: &'a str,
        begin: bool,
    },
    #[cfg(feature = "profile")]
    Firing {
        tree: &'a str,
        node: Id<NodeSpec>,
        begin: bool,
    },
    #[cfg(feature = "profile")]
    Call {
        id: Id<Entry>,
        begin: bool,
    },
    #[cfg(feature = "profile")]
    Native {
        id: Id<Entry>,
        kind: Kind,
        args: &'a [Vals],
        found: &'a Vals,
    },
    #[cfg(feature = "profile")]
    Memo {
        op: MemoOp,
        key: &'a Key,
        vals: &'a Vals,
    },
    #[cfg(feature = "profile")]
    Stored {
        key: &'a Key,
        vals: &'a Vals,
        deps: u64,
        stamp: u64,
        within: &'a Option<(u64, crate::program::Reads)>,
        capped: bool,
        size: usize,
    },
    #[cfg(feature = "profile")]
    Rule {
        src: &'a str,
        fired: Option<bool>,
    },
    #[cfg(feature = "profile")]
    Case {
        src: Option<&'a str>,
        group: u16,
        at: usize,
        matched: bool,
    },
    #[cfg(feature = "profile")]
    Guard {
        at: usize,
        holds: &'a Vals,
    },
    #[cfg(feature = "profile")]
    Value {
        group: u16,
        at: usize,
        found: &'a Vals,
    },
    #[cfg(feature = "profile")]
    Select {
        index: Id<IndexSpec>,
        scanned: u32,
        matched: u32,
    },
    #[cfg(feature = "profile")]
    Engine {
        what: &'a str,
        begin: bool,
    },
    #[cfg(feature = "profile")]
    Emit(&'a Edge),
    Transition(&'a Transition),
    Checkpoint {
        machine: &'static str,
        of: &'a str,
        at: usize,
        dirty: usize,
        edges: usize,
    },
    Enter {
        phase: &'a str,
        round: Option<usize>,
        tree: &'a str,
    },
    Exit {
        outcome: Outcome,
        counts: VmCounts,
    },
    Killed(&'a Stop),
    Unmounted {
        tree: &'a str,
        frontend: &'a str,
        reason: &'a str,
    },
}

#[cfg(feature = "profile")]
#[derive(Clone, Copy)]
pub enum MemoOp {
    Busy,
    Hit { deps: u64, stamp: u64 },
    Miss,
    Rerun,
    Capped,
    Discarded,
}

#[derive(Clone, Copy, Default)]
pub struct VmCounts {
    pub steps: u64,
    pub calls: u64,
    pub hits: u64,
    pub misses: u64,
    pub memo_entries: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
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
