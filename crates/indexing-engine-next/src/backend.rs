use std::sync::Arc;

pub use crate::clock::{Clock, SystemClock};
pub use crate::stream::{EventConsumer, EventDelivery, EventStream, StreamEvent};
pub use crate::task::{Delivery, InFlight, TaskMessage, TaskProgress, TaskQueue, WorkerKey};
pub use crate::trigger::TimerKey;
pub use crate::versioned::{DeleteOutcome, Revision, Versioned, VersionedStore, WriteOutcome};

use crate::lease::{Lease, LeaseRules};
use crate::task::TaskId;

#[derive(Clone)]
pub struct Backend {
    pub clock: Arc<dyn Clock>,
    pub queue: Arc<dyn TaskQueue>,
    pub leases: Arc<dyn VersionedStore<WorkerKey, Lease>>,
    pub pending: Arc<dyn VersionedStore<WorkerKey, TaskMessage>>,
    pub progress: Arc<dyn VersionedStore<TaskId, TaskProgress>>,
    pub timers: Arc<dyn VersionedStore<TimerKey, u64>>,
    pub events: Option<Arc<dyn EventStream>>,
    pub lease_rules: LeaseRules,
}
