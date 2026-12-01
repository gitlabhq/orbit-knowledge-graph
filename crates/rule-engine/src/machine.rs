use crate::Out;
use crate::observe::Event;
use crate::sentinel::{Cut, Killed};
use crate::tree::{Edge, Tree};
use crate::{Engine, Id};

pub trait Status {
    const MACHINE: &'static str;
    fn name(&self) -> &'static str;
    fn at(&self) -> Option<usize> {
        None
    }
}

pub(crate) struct Machine<'e, S: Status> {
    engine: &'e Engine,
    of: &'e str,
    pub(crate) at: S,
}

impl<'e, S: Status> Machine<'e, S> {
    pub(crate) fn start(engine: &'e Engine, of: &'e str, at: S) -> Self {
        engine.on(Event::Transition(Transition {
            machine: S::MACHINE,
            of,
            at: at.at(),
            from: "",
            to: at.name(),
        }));
        Self { engine, of, at }
    }

    pub(crate) fn go(&mut self, to: S) {
        self.engine.on(Event::Transition(Transition {
            machine: S::MACHINE,
            of: self.of,
            at: to.at().or(self.at.at()),
            from: self.at.name(),
            to: to.name(),
        }));
        self.at = to;
    }

    pub(crate) fn checkpoint(&self, checkpoint: Checkpoint<'_>) {
        self.engine.on(Event::Checkpoint(checkpoint));
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) struct Transition<'a> {
    pub machine: &'static str,
    pub of: &'a str,
    pub at: Option<usize>,
    pub from: &'static str,
    pub to: &'static str,
}

#[derive(Clone, Copy)]
pub struct Checkpoint<'a> {
    pub machine: &'static str,
    pub of: &'a str,
    pub at: usize,
    pub dirty: &'a [Id<Tree>],
    pub edges: &'a [Edge],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Start,
    Round { n: usize, dirty: usize },
    Stable,
    Capped,
    Killed,
}

impl Status for Phase {
    const MACHINE: &'static str = "phase";

    fn name(&self) -> &'static str {
        match self {
            Phase::Start => "start",
            Phase::Round { .. } => "round",
            Phase::Stable => "stable",
            Phase::Capped => "capped",
            Phase::Killed => "killed",
        }
    }

    fn at(&self) -> Option<usize> {
        match self {
            Phase::Round { n, .. } => Some(*n),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Round {
    Pending { n: usize, trees: usize },
    Walking(usize),
    Committed(usize),
}

impl Status for Round {
    const MACHINE: &'static str = "round";

    fn name(&self) -> &'static str {
        match self {
            Round::Pending { .. } => "pending",
            Round::Walking(_) => "walking",
            Round::Committed(_) => "committed",
        }
    }

    fn at(&self) -> Option<usize> {
        match *self {
            Round::Pending { n, .. } | Round::Walking(n) | Round::Committed(n) => Some(n),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Group {
    Start,
    Pass(usize),
    Stable,
    Capped,
    Killed,
}

impl Status for Group {
    const MACHINE: &'static str = "group";

    fn name(&self) -> &'static str {
        match self {
            Group::Start => "start",
            Group::Pass(_) => "pass",
            Group::Stable => "stable",
            Group::Capped => "capped",
            Group::Killed => "killed",
        }
    }

    fn at(&self) -> Option<usize> {
        match self {
            Group::Pass(n) => Some(*n),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Run {
    Phases,
    Done,
    Failed,
}

impl Status for Run {
    const MACHINE: &'static str = "run";

    fn name(&self) -> &'static str {
        match self {
            Run::Phases => "phases",
            Run::Done => "done",
            Run::Failed => "failed",
        }
    }
}

/// How a phase ended, and what it wrote: a capped or killed phase's output
/// is its last committed round's, not a fixpoint.
pub enum End {
    Stable(Out),
    Capped { out: Out, cut: Cut },
    Killed { killed: Killed, kept: Out },
}

impl End {
    pub fn status(&self) -> Phase {
        match self {
            End::Stable(_) => Phase::Stable,
            End::Capped { .. } => Phase::Capped,
            End::Killed { .. } => Phase::Killed,
        }
    }

    pub fn out(&mut self) -> &mut Out {
        match self {
            End::Stable(out) | End::Capped { out, .. } | End::Killed { kept: out, .. } => out,
        }
    }
}
