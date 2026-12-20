pub mod clock;
pub mod dead_letter;
pub mod events;
pub mod ledger;
pub mod queue;
pub mod store;

use std::sync::Arc;

pub use clock::{Clock, SystemClock};
pub use dead_letter::{DeadLetter, DeadLetterQueue};
pub use events::{EventConsumer, EventDelivery, EventStream, StartPolicy, StreamEvent};
pub use queue::{Delivery, InFlight, TaskMessage, TaskProgress, TaskQueue, WorkerKey};
pub use store::{
    DeleteOutcome, KeyValueStore, PoolPermitKey, Revision, StoreKey, TimerKey, TypedStore,
    Versioned, WriteOutcome,
};

use crate::api::TaskId;
use crate::protocol::lease::{Lease, LeaseRules};

#[derive(Clone)]
pub struct Backend {
    pub clock: Arc<dyn Clock>,
    pub queue: Arc<dyn TaskQueue>,
    pub dead_letters: Arc<dyn DeadLetterQueue>,
    pub state: Arc<dyn KeyValueStore>,
    pub expiring: Arc<dyn KeyValueStore>,
    pub events: Arc<dyn EventStream>,
    pub lease_rules: LeaseRules,
}

impl Backend {
    pub fn leases(&self) -> TypedStore<WorkerKey, Lease> {
        TypedStore::new(Arc::clone(&self.state), "lease")
    }

    pub fn pool_permits(&self) -> TypedStore<PoolPermitKey, Lease> {
        TypedStore::new(Arc::clone(&self.state), "pool")
    }

    pub fn pending(&self) -> TypedStore<WorkerKey, TaskMessage> {
        TypedStore::new(Arc::clone(&self.state), "pending")
    }

    pub fn timers(&self) -> TypedStore<TimerKey, u64> {
        TypedStore::new(Arc::clone(&self.state), "timer")
    }

    pub fn progress(&self) -> TypedStore<TaskId, TaskProgress> {
        TypedStore::new(Arc::clone(&self.expiring), "progress")
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_queue(mut self, queue: Arc<dyn TaskQueue>) -> Self {
        self.queue = queue;
        self
    }

    pub fn with_dead_letters(mut self, dead_letters: Arc<dyn DeadLetterQueue>) -> Self {
        self.dead_letters = dead_letters;
        self
    }

    pub fn with_state(mut self, state: Arc<dyn KeyValueStore>) -> Self {
        self.state = state;
        self
    }

    pub fn with_expiring(mut self, expiring: Arc<dyn KeyValueStore>) -> Self {
        self.expiring = expiring;
        self
    }

    pub fn with_events(mut self, events: Arc<dyn EventStream>) -> Self {
        self.events = events;
        self
    }

    pub fn with_lease_rules(mut self, lease_rules: LeaseRules) -> Self {
        self.lease_rules = lease_rules;
        self
    }
}
