#![deny(clippy::allow_attributes, clippy::allow_attributes_without_reason)]

pub mod backend;
mod builder;
mod clock;
mod config;
pub mod event;
mod failure;
mod lane;
pub mod lease;
pub mod ledger;
pub mod nats;
mod next_step;
mod payload;
mod pending;
mod planner;
pub mod prelude;
mod reconciler;
mod serve;
mod stream;
mod task;
pub mod testkit;
mod trigger;
mod versioned;
mod worker;

pub use builder::{BuildError, Engine, EngineBuilder, Module};
pub use config::{
    ClusterPoolConfig, EngineConfig, InvalidDuration, LaneConfig, MAX_TASK_AGE, NonZeroDuration,
    PoolConfig, TimerConfig, read_duration,
};
pub use lane::{InvalidLane, InvalidLaneId, Lane, LaneId};
pub use payload::{Key, Payload, Tenant};
pub use planner::{PlanContext, PlanError, Planner, Submit};
pub use reconciler::{ReconcileContext, ReconcileError, Reconciler};
pub use serve::SubmitTask;
pub use task::{JobId, TaskId};
pub use trigger::{DoneTrigger, EventBatch, Fired, Trigger};
pub use worker::{
    Access, Exclusive, Outcome, Permit, PoolRequest, Shared, TaskContext, TaskError, Worker,
};
