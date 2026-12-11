pub mod clock;
pub mod events;
pub mod ledger;
pub mod observer;
pub mod queue;
pub mod store;

use std::sync::Arc;

pub use clock::{Clock, SystemClock};
pub use events::{EventConsumer, EventDelivery, EventStream, StartPolicy, StreamEvent};
pub use queue::{Delivery, InFlight, TaskMessage, TaskProgress, TaskQueue, WorkerKey};
pub use store::{
    DeleteOutcome, PoolPermitKey, Revision, TimerKey, Versioned, VersionedStore, WriteOutcome,
};

use crate::api::TaskId;
use crate::protocol::lease::{Lease, LeaseRules};

#[derive(Clone)]
pub struct Backend {
    pub clock: Arc<dyn Clock>,
    pub queue: Arc<dyn TaskQueue>,
    pub leases: Arc<dyn VersionedStore<WorkerKey, Lease>>,
    pub pool_permits: Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    pub pending: Arc<dyn VersionedStore<WorkerKey, TaskMessage>>,
    pub progress: Arc<dyn VersionedStore<TaskId, TaskProgress>>,
    pub timers: Arc<dyn VersionedStore<TimerKey, u64>>,
    pub events: Arc<dyn EventStream>,
    pub lease_rules: LeaseRules,
}
