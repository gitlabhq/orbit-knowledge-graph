use std::time::Duration;

use crate::config::{LaneConfig, format_duration};
use crate::event::Failure;
use crate::lane::Lane;
use crate::worker::{Completion, EncodedOutcome, TaskError, TaskErrorKind};

const RETRY_BACKOFF: [Duration; 4] = [
    Duration::from_secs(1),
    Duration::from_secs(10),
    Duration::from_secs(60),
    Duration::from_secs(300),
];
const INCOMPATIBLE_REDELIVERY: Duration = Duration::from_secs(30);

pub(crate) enum Attempt {
    Finished(EncodedOutcome),
    Failed(FailedRun),
}

pub(crate) enum FailedRun {
    Error(TaskError),
    TimedOut,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NextStep {
    Retry { after: Duration },
    Redeliver { after: Duration },
    PauseLane { after: Duration },
    MoveLane { to: Lane },
    DeadLetter { class: &'static str, reason: String },
}

impl Attempt {
    pub(crate) fn describe(&self) -> &'static str {
        match self {
            Attempt::Finished(outcome) => match outcome.completion {
                Completion::Done(_) => "done",
                Completion::NoChange => "no change",
            },
            Attempt::Failed(failed) => failed.describe(),
        }
    }
}

impl FailedRun {
    pub(crate) fn describe(&self) -> &'static str {
        match self {
            FailedRun::Error(error) => error.describe(),
            FailedRun::TimedOut => "timed out",
        }
    }

    pub(crate) fn build_failure(&self) -> Failure {
        match self {
            FailedRun::Error(error) => Failure::new(error.kind(), error),
            FailedRun::TimedOut => Failure::new("timed_out", "the run passed the lane timeout"),
        }
    }
}

impl NextStep {
    pub(crate) fn decide(
        failed: FailedRun,
        attempts_used: u16,
        age: Duration,
        lane: &LaneConfig,
    ) -> Self {
        if age >= lane.max_age {
            return Self::DeadLetter {
                class: "expired",
                reason: format!(
                    "the task is older than its max age of {}",
                    format_duration(lane.max_age)
                ),
            };
        }

        let error = match failed {
            FailedRun::TimedOut => return Self::decide_after_timeout(attempts_used, lane),
            FailedRun::Error(error) => error,
        };
        match error.into_kind() {
            TaskErrorKind::Failed(error) => {
                Self::retry_or_dead_letter(attempts_used, format!("{error:#}"))
            }
            TaskErrorKind::Permanent(error) => Self::DeadLetter {
                class: "permanent",
                reason: format!("{error:#}"),
            },
            TaskErrorKind::Defer { after, .. } => Self::Redeliver { after },
            TaskErrorKind::Throttle { after, .. } => Self::PauseLane { after },
            TaskErrorKind::Incompatible { .. } => Self::Redeliver {
                after: INCOMPATIBLE_REDELIVERY,
            },
        }
    }

    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Retry { after } => format!("retry in {}", format_duration(*after)),
            Self::Redeliver { after } => format!("redeliver in {}", format_duration(*after)),
            Self::PauseLane { after } => format!("pause the lane for {}", format_duration(*after)),
            Self::MoveLane { to } => format!("move to {to}"),
            Self::DeadLetter { class, reason } => format!("dead-letter as {class}: {reason}"),
        }
    }

    fn decide_after_timeout(attempts_used: u16, lane: &LaneConfig) -> Self {
        let reason = format!(
            "the task ran longer than the lane timeout of {}",
            format_duration(lane.timeout)
        );
        match &lane.on_timeout {
            Some(next) if usize::from(attempts_used) < RETRY_BACKOFF.len() => Self::MoveLane {
                to: next.lane().clone(),
            },
            _ => Self::retry_or_dead_letter(attempts_used, reason),
        }
    }

    fn retry_or_dead_letter(attempts_used: u16, reason: String) -> Self {
        match RETRY_BACKOFF.get(usize::from(attempts_used)) {
            Some(after) => Self::Retry { after: *after },
            None => Self::DeadLetter {
                class: "failed",
                reason,
            },
        }
    }
}
