use std::sync::Arc;

use crate::clock::Clock;
use crate::lease::{Lease, LeaseRules};
use crate::ledger::Ledger;
use crate::stream::EventStream;
use crate::task::{TaskId, TaskMessage, TaskProgress, TaskQueue, WorkerKey};
use crate::trigger::TimerKey;
use crate::versioned::VersionedStore;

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

#[derive(Clone)]
pub(crate) struct Ports {
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) queue: Arc<dyn TaskQueue>,
    pub(crate) leases: Arc<dyn VersionedStore<WorkerKey, Lease>>,
    pub(crate) pending: Arc<dyn VersionedStore<WorkerKey, TaskMessage>>,
    pub(crate) progress: Arc<dyn VersionedStore<TaskId, TaskProgress>>,
    pub(crate) timers: Arc<dyn VersionedStore<TimerKey, u64>>,
    pub(crate) events: Option<Arc<dyn EventStream>>,
    pub(crate) ledger: Arc<dyn Ledger>,
}

impl Ports {
    pub(crate) fn new(backend: Backend, ledger: Arc<dyn Ledger>) -> Self {
        Self {
            clock: backend.clock,
            queue: backend.queue,
            leases: backend.leases,
            pending: backend.pending,
            progress: backend.progress,
            timers: backend.timers,
            events: backend.events,
            ledger,
        }
    }
}
