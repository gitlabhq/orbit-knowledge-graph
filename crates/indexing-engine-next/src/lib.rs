#![deny(clippy::allow_attributes, clippy::allow_attributes_without_reason)]

mod backend;
mod builder;
pub mod clock;
mod config;
mod event;
mod lane;
pub mod lease;
mod ledger;
pub mod nats;
mod next_step;
mod payload;
mod pending;
mod planner;
pub mod prelude;
mod reconciler;
mod runner;
mod stream;
mod submit;
pub mod task;
pub mod testkit;
mod trigger;
pub mod versioned;
mod worker;

pub use backend::Backend;
pub use builder::{BuildError, Engine, EngineBuilder};
pub use config::{
    ClusterPoolConfig, EngineConfig, InvalidDuration, LaneConfig, MAX_TASK_AGE, NonZeroDuration,
    PoolConfig, TimerConfig, read_duration,
};
pub use event::{
    EngineEvent, Failure, LaneEvent, LaneStep, Observer, TaskEvent, TaskIdentity, TaskStep,
    TriggerEvent, TriggerStep,
};
pub use lane::{InvalidLaneId, Lane, LaneId};
pub use ledger::{JobId, JobSummary, Ledger, LedgerEntry, LogLedger, TaskEnd, TaskResult};
pub use next_step::NextStep;
pub use payload::{Key, Payload, Tenant};
pub use planner::{PlanContext, PlanError, Planner, Submit};
pub use reconciler::{ReconcileContext, ReconcileError, Reconciler};
pub use stream::{EventConsumer, EventDelivery, EventStream, StreamEvent};
pub use trigger::{DoneTrigger, EventBatch, Fired, TimerKey, Trigger};
pub use worker::{
    Access, Exclusive, Outcome, Permit, PoolRequest, Shared, TaskContext, TaskError, Worker,
};
