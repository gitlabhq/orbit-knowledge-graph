use crate::observe::{Event, Mark, Transition};
use crate::program::out::Out;
use crate::run::Engine;
use crate::sentinel::{Cut, Killed};

pub trait Status {
    const MACHINE: &'static str;
    fn name(&self) -> &'static str;
    fn at(&self) -> Option<usize> {
        None
    }
    fn allows(&self, to: &Self) -> bool;
    fn terminal(&self) -> bool;
}

pub(crate) struct Machine<'e, S: Status> {
    engine: &'e Engine,
    log: &'e Log,
    of: &'e str,
    pub(crate) at: S,
}

impl<'e, S: Status> Machine<'e, S> {
    pub(crate) fn start(engine: &'e Engine, log: &'e Log, of: &'e str, at: S) -> Self {
        let machine = Self {
            engine,
            log,
            of,
            at,
        };
        machine.record("", machine.at.name(), machine.at.at());
        machine
    }

    pub(crate) fn go(&mut self, to: S) {
        debug_assert!(
            !to.terminal(),
            "{} {} ends through end",
            S::MACHINE,
            to.name()
        );
        self.step(to);
    }

    pub(crate) fn end(mut self, to: S) {
        debug_assert!(to.terminal(), "{} {} does not end", S::MACHINE, to.name());
        self.step(to);
    }

    fn step(&mut self, to: S) {
        debug_assert!(
            self.at.allows(&to),
            "{} cannot move from {} to {}",
            S::MACHINE,
            self.at.name(),
            to.name()
        );
        self.record(self.at.name(), to.name(), to.at().or(self.at.at()));
        self.at = to;
    }

    fn record(&self, from: &'static str, to: &'static str, at: Option<usize>) {
        let transition = Transition {
            machine: S::MACHINE,
            of: self.of.to_string(),
            at,
            from,
            to,
        };
        self.engine.on(Event::Transition(&transition));
        self.log.push(transition);
    }

    pub(crate) fn checkpoint(&self, checkpoint: Mark<'_>) {
        self.engine.on(Event::Checkpoint(checkpoint));
    }
}

pub(crate) struct Log(Option<std::cell::RefCell<Vec<Transition>>>);

impl Log {
    pub(crate) fn new(keep: bool) -> Self {
        Self(keep.then(Default::default))
    }

    fn push(&self, transition: Transition) {
        if let Some(log) = &self.0 {
            log.borrow_mut().push(transition);
        }
    }

    pub(crate) fn take(self) -> Vec<Transition> {
        self.0
            .map(std::cell::RefCell::into_inner)
            .unwrap_or_default()
    }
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

    fn allows(&self, to: &Self) -> bool {
        matches!(
            (self, to),
            (Phase::Start, Phase::Round { .. } | Phase::Stable)
                | (
                    Phase::Round { .. },
                    Phase::Round { .. } | Phase::Stable | Phase::Capped | Phase::Killed
                )
        )
    }

    fn terminal(&self) -> bool {
        matches!(self, Phase::Stable | Phase::Capped | Phase::Killed)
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

    fn allows(&self, to: &Self) -> bool {
        matches!(
            (self, to),
            (Round::Pending { n, .. }, Round::Walking(m)) | (Round::Walking(n), Round::Committed(m))
                if n == m
        )
    }

    fn terminal(&self) -> bool {
        matches!(self, Round::Committed(_))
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

    fn allows(&self, to: &Self) -> bool {
        match (self, to) {
            (Group::Start, Group::Pass(_)) => true,
            (Group::Pass(n), Group::Pass(m)) => *m == n + 1,
            (Group::Pass(_), Group::Stable | Group::Capped | Group::Killed) => true,
            _ => false,
        }
    }

    fn terminal(&self) -> bool {
        matches!(self, Group::Stable | Group::Capped | Group::Killed)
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

    fn allows(&self, to: &Self) -> bool {
        matches!((self, to), (Run::Phases, Run::Done | Run::Failed))
    }

    fn terminal(&self) -> bool {
        matches!(self, Run::Done | Run::Failed)
    }
}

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
