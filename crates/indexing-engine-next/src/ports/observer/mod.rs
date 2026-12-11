mod log;
mod metrics;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

pub use crate::api::Failure;
pub use crate::protocol::retry::NextStep;
pub use metrics::MetricsObserver;

use super::queue::TaskMessage;
use crate::api::lane::{Lane, LaneId};
use crate::api::payload::{Key, Tenant};
use crate::api::{JobId, TaskId};
use crate::protocol::lease::Hold;

pub(crate) use log::LogObserver;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineEvent {
    Task(TaskEvent),
    Lane(LaneEvent),
    Slot(SlotEvent),
    Pool(PoolEvent),
    Trigger(TriggerEvent),
    Reconcile(ReconcileEvent),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskEvent {
    pub at: SystemTime,
    pub task: TaskIdentity,
    pub step: TaskStep,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskIdentity {
    pub job: JobId,
    pub id: TaskId,
    pub tenant: Tenant,
    pub worker: String,
    pub key: Key,
    pub lane: Lane,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskStep {
    Submitted {
        already_pending: bool,
    },
    Published,
    Delivered,
    LeaseAcquired(Hold),
    GivenBack {
        delay: Duration,
    },
    Started {
        cleared_pending: bool,
        waited: Duration,
        attempt: u16,
    },
    Renewed(Hold),
    RenewalLost,
    RenewalFailed(Failure),
    Finished {
        released_lease: bool,
        changed: bool,
        duration: Duration,
        rows: u64,
    },
    Failed {
        failure: Failure,
        next: NextStep,
        duration: Duration,
    },
    Abandoned(Failure),
    PortCallFailed(Failure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneEvent {
    pub at: SystemTime,
    pub lane: LaneId,
    pub step: LaneStep,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaneStep {
    PullFailed(Failure),
    Panicked(Failure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotEvent {
    pub lane: LaneId,
    pub step: SlotStep,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotStep {
    Acquired,
    Released,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolEvent {
    pub pool: String,
    pub step: PoolStep,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolStep {
    Acquired { waited: Duration },
    TimedOut { waited: Duration },
    Lost,
    Released,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TriggerKind {
    Timer,
    Stream,
    Done,
    Manual,
    Sweep,
}

impl TriggerKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Timer => "timer",
            Self::Stream => "stream",
            Self::Done => "done",
            Self::Manual => "manual",
            Self::Sweep => "sweep",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggerEvent {
    pub at: SystemTime,
    pub planner: &'static str,
    pub step: TriggerStep,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TriggerStep {
    Planned {
        kind: TriggerKind,
        duration: Duration,
        tasks: usize,
        events: usize,
    },
    PullFailed {
        kind: TriggerKind,
        failure: Failure,
    },
    PlanFailed {
        kind: TriggerKind,
        failure: Failure,
        retry_after: Option<Duration>,
    },
    Dropped {
        kind: TriggerKind,
        events: usize,
        failure: Failure,
    },
    SettleFailed {
        kind: TriggerKind,
        failure: Failure,
    },
    ClaimFailed {
        kind: TriggerKind,
        failure: Failure,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconcileEvent {
    pub at: SystemTime,
    pub reconciler: &'static str,
    pub step: ReconcileStep,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReconcileStep {
    Completed { duration: Duration },
    Failed(Failure),
    TimedOut { limit: Duration },
    ClaimFailed(Failure),
}

pub trait Observer: Send + Sync + 'static {
    fn observe(&self, event: &EngineEvent);
}

pub(crate) struct Observers(Vec<Arc<dyn Observer>>);

impl EngineEvent {
    pub(crate) fn of_task(message: &TaskMessage, at: SystemTime, step: TaskStep) -> Self {
        Self::Task(TaskEvent {
            at,
            task: TaskIdentity {
                job: message.job,
                id: message.task,
                tenant: message.tenant.clone(),
                worker: message.worker.clone(),
                key: message.key.clone(),
                lane: message.lane.clone(),
            },
            step,
        })
    }
}

impl TaskStep {
    pub fn name(&self) -> &'static str {
        match self {
            TaskStep::Submitted { .. } => "submitted",
            TaskStep::Published => "published",
            TaskStep::Delivered => "delivered",
            TaskStep::LeaseAcquired(_) => "lease_acquired",
            TaskStep::GivenBack { .. } => "given_back",
            TaskStep::Started { .. } => "started",
            TaskStep::Renewed(_) => "renewed",
            TaskStep::RenewalLost => "renewal_lost",
            TaskStep::RenewalFailed(_) => "renewal_failed",
            TaskStep::Finished { .. } => "finished",
            TaskStep::Failed { .. } => "failed",
            TaskStep::Abandoned(_) => "abandoned",
            TaskStep::PortCallFailed(_) => "port_call_failed",
        }
    }

    pub fn failure(&self) -> Option<&Failure> {
        match self {
            TaskStep::RenewalFailed(failure)
            | TaskStep::Failed { failure, .. }
            | TaskStep::Abandoned(failure)
            | TaskStep::PortCallFailed(failure) => Some(failure),
            TaskStep::Submitted { .. }
            | TaskStep::Published
            | TaskStep::Delivered
            | TaskStep::LeaseAcquired(_)
            | TaskStep::GivenBack { .. }
            | TaskStep::Started { .. }
            | TaskStep::Renewed(_)
            | TaskStep::RenewalLost
            | TaskStep::Finished { .. } => None,
        }
    }
}

impl Observers {
    pub(crate) fn new(observers: Vec<Arc<dyn Observer>>) -> Self {
        Self(observers)
    }
}

impl<O: Observer + ?Sized> Observer for Arc<O> {
    fn observe(&self, event: &EngineEvent) {
        O::observe(self, event);
    }
}

impl Observer for Observers {
    fn observe(&self, event: &EngineEvent) {
        for observer in &self.0 {
            observer.observe(event);
        }
    }
}
