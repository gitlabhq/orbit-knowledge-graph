use std::sync::Arc;

use crate::clock::Clock;
use crate::lease::Lease;
use crate::ledger::Ledger;
use crate::stream::EventStream;
use crate::task::{TaskId, TaskMessage, TaskProgress, TaskQueue, WorkerKey};
use crate::trigger::TimerKey;
use crate::versioned::VersionedStore;

#[derive(Clone)]
pub struct Ports {
    pub clock: Arc<dyn Clock>,
    pub queue: Arc<dyn TaskQueue>,
    pub leases: Arc<dyn VersionedStore<WorkerKey, Lease>>,
    pub pending: Arc<dyn VersionedStore<WorkerKey, TaskMessage>>,
    pub progress: Arc<dyn VersionedStore<TaskId, TaskProgress>>,
    pub ledger: Arc<dyn Ledger>,
    pub events: Arc<dyn EventStream>,
    pub timers: Arc<dyn VersionedStore<TimerKey, u64>>,
}
