use std::sync::Arc;

use crate::base::id::Id;
use crate::program::counters::Counts;
use crate::sentinel::Stop;
use crate::tree::NodeSpec;

#[cfg(feature = "profile")]
mod tsv;
#[cfg(feature = "profile")]
pub use tsv::Tsv;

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
}

#[derive(Clone, Copy)]
pub enum Event<'a> {
    /// A function call through the VM, opening or closing; `module` is empty for a definition.
    #[cfg(feature = "profile")]
    Call {
        module: &'a str,
        name: &'a str,
        begin: bool,
    },
    /// A memo lookup by key hash: a hit, a miss, or a call already open on the stack.
    #[cfg(feature = "profile")]
    Memo {
        name: &'a str,
        key: u64,
        op: MemoOp,
    },
    /// A stored memo entry's bytes: the table slot, and the heap of its key, value, deps and cycle reads.
    #[cfg(feature = "profile")]
    Stored {
        name: &'a str,
        key: u64,
        bytes: [usize; 5],
        deps: usize,
    },
    /// A case tried at a node: opening, then whether it fired.
    #[cfg(feature = "profile")]
    Rule {
        src: &'a str,
        fired: Option<bool>,
    },
    /// A walk finished one tree.
    #[cfg(feature = "profile")]
    Tree {
        node: &'a str,
        tree: &'a str,
    },
    /// The current thread starts a step of a plan node: open, call, apply, close or drop.
    #[cfg(feature = "profile")]
    Started {
        node: u32,
        step: &'static str,
    },
    /// A plan node, once per run.
    Plan {
        at: u32,
        name: &'a str,
    },
    /// One partition call of a node in a loop pass.
    Ran {
        node: u32,
        part: u32,
        pass: u32,
        ns: u64,
    },
    /// A partition queued again because a resource it read moved.
    Requeued {
        node: u32,
        part: u32,
        pass: u32,
    },
    /// The rows only a finished node's items could read, dropped.
    Released {
        node: u32,
        rows: usize,
    },
    /// A derived value built.
    Built {
        res: u16,
        part: u32,
    },
    Fired {
        at: u32,
        tree: &'a str,
        node: Id<NodeSpec>,
    },
    Dirty {
        resource: u32,
        cause: u32,
    },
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
    /// A walk node's calls of one function on one tree.
    Counted {
        node: &'a str,
        tree: &'a str,
        function: &'a str,
        counts: Counts,
    },
    Unmounted {
        tree: &'a str,
        frontend: &'a str,
        reason: &'a str,
    },
}

#[cfg(feature = "profile")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MemoOp {
    Hit,
    Miss,
    Busy,
    /// A cycle head's body ran again: the round it starts.
    Round(u32),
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
