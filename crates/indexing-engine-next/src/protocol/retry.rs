use std::time::Duration;

use crate::api::Failure;
use crate::api::config::{LaneConfig, format_duration};
use crate::api::lane::Lane;
use crate::api::worker::{EncodedOutcome, TaskError, TaskErrorKind};

pub(crate) const RETRY_BACKOFF: [Duration; 4] = [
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
    DeliveredTooOften { delivery_count: u64 },
    Panicked { message: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NextStep {
    Retry { after: Duration },
    Redeliver { after: Duration },
    PauseLane { after: Duration },
    MoveLane { to: Lane },
    DeadLetter { class: &'static str, reason: String },
}

impl FailedRun {
    pub(crate) fn build_failure(&self) -> Failure {
        match self {
            FailedRun::Error(error) => Failure::new(error.kind(), error),
            FailedRun::TimedOut => Failure::new("timed_out", "the run passed the lane timeout"),
            FailedRun::DeliveredTooOften { delivery_count } => Failure::new(
                "delivered_too_often",
                format!("the queue delivered the task {delivery_count} times"),
            ),
            FailedRun::Panicked { message } => Failure::new("worker_panicked", message),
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

        let time_left = lane.max_age - age;
        Self::decide_failure(failed, attempts_used, lane).cap_delay(time_left)
    }

    fn decide_failure(failed: FailedRun, attempts_used: u16, lane: &LaneConfig) -> Self {
        let error = match failed {
            FailedRun::TimedOut => return Self::decide_after_timeout(attempts_used, lane),
            FailedRun::DeliveredTooOften { delivery_count } => {
                return Self::DeadLetter {
                    class: "poison",
                    reason: format!("the queue delivered the task {delivery_count} times"),
                };
            }
            FailedRun::Panicked { message } => {
                return Self::DeadLetter {
                    class: "panicked",
                    reason: message,
                };
            }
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

    fn cap_delay(self, time_left: Duration) -> Self {
        match self {
            Self::Retry { after } => Self::Retry {
                after: after.min(time_left),
            },
            Self::Redeliver { after } => Self::Redeliver {
                after: after.min(time_left),
            },
            Self::PauseLane { after } => Self::PauseLane {
                after: after.min(time_left),
            },
            Self::MoveLane { .. } | Self::DeadLetter { .. } => self,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Retry { .. } => "retry",
            Self::Redeliver { .. } => "redeliver",
            Self::PauseLane { .. } => "pause_lane",
            Self::MoveLane { .. } => "move_lane",
            Self::DeadLetter { .. } => "dead_letter",
        }
    }

    #[cfg(any(test, feature = "testkit"))]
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
            Some(next) if usize::from(attempts_used) < RETRY_BACKOFF.len() => {
                Self::MoveLane { to: next.clone() }
            }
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
