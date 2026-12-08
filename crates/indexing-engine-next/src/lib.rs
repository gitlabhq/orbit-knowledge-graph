#![deny(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::unreachable,
    clippy::unwrap_used
)]

mod api;
mod engine;
pub mod nats;
mod ports;
pub mod prelude;
mod protocol;
#[expect(clippy::panic, reason = "testkit fails tests by panicking")]
pub mod testkit;

pub use api::config::{
    ClusterPoolConfig, EngineConfig, InvalidDuration, LaneConfig, MAX_LANE_AGE, MAX_TASK_AGE,
    NonZeroDuration, PoolConfig, TimerConfig, read_duration,
};
pub use api::lane::{InvalidLane, InvalidLaneId, Lane, LaneId};
pub use api::payload::{Key, Payload, Tenant};
pub use api::planner::{PlanContext, PlanError, Planner, Submit};
pub use api::reconciler::{ReconcileContext, ReconcileError, Reconciler};
pub use api::trigger::{DoneTrigger, EventBatch, Fired, Trigger};
pub use api::worker::{
    Access, Exclusive, Outcome, Permit, PoolRequest, Shared, TaskContext, TaskError, Worker,
};
pub use api::{JobId, TaskId};
pub use engine::{BuildError, Engine, EngineBuilder, Module, SubmitTask};

pub mod backend {
    pub use crate::ports::{
        Backend, Clock, DeleteOutcome, Delivery, EventConsumer, EventDelivery, EventStream,
        InFlight, PoolPermitKey, Revision, StartPolicy, StreamEvent, SystemClock, TaskMessage,
        TaskProgress, TaskQueue, TimerKey, Versioned, VersionedStore, WorkerKey, WriteOutcome,
    };
}

pub mod event {
    pub use crate::ports::observer::{
        EngineEvent, Failure, LaneEvent, LaneStep, MetricsObserver, NextStep, Observer, PoolEvent,
        PoolStep, ReconcileEvent, ReconcileStep, SlotEvent, SlotStep, TaskEvent, TaskIdentity,
        TaskStep, TriggerEvent, TriggerKind, TriggerStep,
    };
}

pub mod lease {
    pub use crate::protocol::lease::{
        Claim, Fence, HeldLease, Hold, HolderId, Lease, LeaseRules, Renewal,
    };
}

pub mod ledger {
    pub use crate::ports::ledger::{
        JobSummary, Ledger, LedgerEntry, LogLedger, TaskEnd, TaskResult,
    };
}
