use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::api::TaskId;
use crate::api::config::MAX_TASK_AGE;
use crate::api::lane::LaneId;
use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::queue::{Delivery, InFlight, TaskMessage, TaskProgress, TaskQueue};
use crate::ports::store::{
    DeleteOutcome, PoolPermitKey, Revision, TimerKey, Versioned, VersionedStore, WriteOutcome,
};
use crate::protocol::lease::{Lease, LeaseRules};
use crate::testkit::events::MemoryEventStream;
use crate::testkit::ledger::MemoryLedger;

const ACK_WAIT: Duration = Duration::from_secs(30);
const LEASE_RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(5),
};

pub struct MemoryBackend {
    backend: Backend,
    progress: Arc<MemoryStore<TaskId, TaskProgress>>,
    ledger: Arc<MemoryLedger>,
    events: MemoryEventStream,
    queue: Arc<QueueState>,
    stores: Vec<Arc<dyn Wipe>>,
}

struct MemoryClock {
    started_at: Instant,
}

struct MemoryStore<K, V> {
    entries: Mutex<StoreState<K, V>>,
    expire_after: Option<Duration>,
}

struct StoreState<K, V> {
    last_revision: u64,
    entries: HashMap<K, StoredEntry<V>>,
}

struct StoredEntry<V> {
    versioned: Versioned<V>,
    expires_at: Option<Instant>,
}

struct MemoryQueue {
    state: Arc<QueueState>,
}

#[derive(Default)]
struct QueueState {
    messages: Mutex<Vec<QueuedMessage>>,
    changed: Notify,
}

struct QueuedMessage {
    message: TaskMessage,
    lane: LaneId,
    state: MessageState,
    deliveries: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MessageState {
    ReadyAt(Instant),
    InFlightUntil(Instant),
    Acked,
}

struct MemoryInFlight {
    queue: Arc<QueueState>,
    message: usize,
}

trait Wipe: Send + Sync {
    fn wipe(&self);
}

impl Default for MemoryBackend {
    fn default() -> Self {
        let leases = Arc::new(MemoryStore::default());
        let pool_permits = Arc::new(MemoryStore::default());
        let timers = Arc::new(MemoryStore::default());
        let pending = Arc::new(MemoryStore::default());
        let progress = Arc::new(MemoryStore::expiring_after(MAX_TASK_AGE));
        let queue = Arc::new(QueueState::default());
        let ledger = Arc::new(MemoryLedger::default());
        let events = MemoryEventStream::default();
        let backend = Backend {
            clock: Arc::new(MemoryClock {
                started_at: Instant::now(),
            }),
            queue: Arc::new(MemoryQueue {
                state: queue.clone(),
            }),
            leases: leases.clone(),
            pool_permits: pool_permits.clone(),
            pending: pending.clone(),
            progress: progress.clone(),
            events: Arc::new(events.clone()),
            timers: timers.clone(),
            lease_rules: LEASE_RULES,
        };
        Self {
            backend,
            progress: progress.clone(),
            ledger,
            events,
            queue,
            stores: vec![leases, pool_permits, pending, progress, timers],
        }
    }
}

impl MemoryBackend {
    pub fn backend(&self) -> Backend {
        self.backend.clone()
    }

    pub fn ledger(&self) -> Arc<MemoryLedger> {
        Arc::clone(&self.ledger)
    }

    pub fn events(&self) -> &MemoryEventStream {
        &self.events
    }

    pub fn ack_wait(&self) -> Duration {
        ACK_WAIT
    }

    pub fn wipe(&self) {
        for store in &self.stores {
            store.wipe();
        }
        self.queue.messages.lock().clear();
    }

    pub fn count_progress_entries(&self) -> usize {
        let state = self.progress.entries.lock();
        let now = Instant::now();
        state
            .entries
            .values()
            .filter(|entry| entry.read_at(now).value.is_some())
            .count()
    }

    pub fn is_idle(&self) -> bool {
        let messages = self.queue.messages.lock();
        messages
            .iter()
            .all(|queued| queued.state == MessageState::Acked)
    }
}

#[async_trait]
impl Clock for MemoryClock {
    async fn now(&self) -> SystemTime {
        UNIX_EPOCH + self.started_at.elapsed()
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

impl<K, V> Default for MemoryStore<K, V> {
    fn default() -> Self {
        Self {
            entries: Mutex::new(StoreState {
                last_revision: 0,
                entries: HashMap::new(),
            }),
            expire_after: None,
        }
    }
}

impl<K, V> MemoryStore<K, V> {
    fn expiring_after(expire_after: Duration) -> Self {
        Self {
            expire_after: Some(expire_after),
            ..Self::default()
        }
    }
}

impl<V: Clone> StoredEntry<V> {
    fn read_at(&self, now: Instant) -> Versioned<V> {
        match self.expires_at {
            Some(expires_at) if expires_at <= now => Versioned::absent(),
            _ => self.versioned.clone(),
        }
    }
}

impl<K: Send, V: Send> Wipe for MemoryStore<K, V> {
    fn wipe(&self) {
        let mut state = self.entries.lock();
        state.last_revision = 0;
        state.entries.clear();
    }
}

impl<K: Eq + Hash + Clone, V: Clone> StoreState<K, V> {
    fn read(&self, key: &K) -> Versioned<V> {
        match self.entries.get(key) {
            Some(entry) => entry.read_at(Instant::now()),
            None => Versioned::absent(),
        }
    }

    fn replace_if_current(
        &mut self,
        key: &K,
        expected: Revision,
        value: Option<V>,
        expire_after: Option<Duration>,
    ) -> Option<Revision> {
        if self.read(key).revision != expected {
            return None;
        }

        self.last_revision += 1;
        let revision = Revision(self.last_revision);
        let entry = StoredEntry {
            versioned: Versioned { value, revision },
            expires_at: expire_after.map(|after| Instant::now() + after),
        };
        self.entries.insert(key.clone(), entry);
        Some(revision)
    }
}

#[async_trait]
impl<K, V> VersionedStore<K, V> for MemoryStore<K, V>
where
    K: Eq + Hash + Clone + Send + Sync,
    V: Clone + Send + Sync,
{
    async fn read(&self, key: &K) -> anyhow::Result<Versioned<V>> {
        Ok(self.entries.lock().read(key))
    }

    async fn write(&self, key: &K, expected: Revision, value: &V) -> anyhow::Result<WriteOutcome> {
        let written = self.entries.lock().replace_if_current(
            key,
            expected,
            Some(value.clone()),
            self.expire_after,
        );
        Ok(match written {
            Some(revision) => WriteOutcome::Written(revision),
            None => WriteOutcome::Conflict,
        })
    }

    async fn delete(&self, key: &K, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        let deleted = self
            .entries
            .lock()
            .replace_if_current(key, expected, None, None);
        Ok(match deleted {
            Some(_) => DeleteOutcome::Deleted,
            None => DeleteOutcome::Conflict,
        })
    }
}

#[async_trait]
impl TaskQueue for MemoryQueue {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        let mut messages = self.state.messages.lock();
        let has_live_copy = messages.iter().any(|queued| {
            queued.message.task == message.task
                && queued.message.moves == message.moves
                && queued.state != MessageState::Acked
        });
        if has_live_copy {
            return Ok(());
        }

        messages.push(QueuedMessage {
            lane: LaneId::new(message.worker.clone(), message.lane.clone()),
            message,
            state: MessageState::ReadyAt(Instant::now()),
            deliveries: 0,
        });
        drop(messages);
        self.state.changed.notify_waiters();
        Ok(())
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        let now = Instant::now();
        let mut messages = self.state.messages.lock();
        let mut deliveries = Vec::new();
        for (index, queued) in messages.iter_mut().enumerate() {
            if deliveries.len() == max {
                break;
            }
            if queued.lane != *lane || !queued.is_deliverable_at(now) {
                continue;
            }

            queued.state = MessageState::InFlightUntil(now + ACK_WAIT);
            queued.deliveries += 1;
            deliveries.push(Delivery {
                message: queued.message.clone(),
                in_flight: Box::new(MemoryInFlight {
                    queue: self.state.clone(),
                    message: index,
                }),
                delivery_count: queued.deliveries,
            });
        }
        Ok(deliveries)
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        loop {
            let changed = self.state.changed.notified();
            let next = self.state.find_next_delivery(lane);
            match next {
                Some(at) if at <= Instant::now() => return,
                Some(at) => {
                    tokio::select! {
                        () = tokio::time::sleep_until(at) => return,
                        () = changed => {}
                    }
                }
                None => changed.await,
            }
        }
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        std::future::pending().await
    }
}

impl QueueState {
    fn find_next_delivery(&self, lane: &LaneId) -> Option<Instant> {
        let messages = self.messages.lock();
        messages
            .iter()
            .filter(|queued| queued.lane == *lane)
            .filter_map(QueuedMessage::find_next_delivery)
            .min()
    }

    fn update(&self, message: usize, change: impl FnOnce(&mut QueuedMessage)) {
        let mut messages = self.messages.lock();
        if let Some(queued) = messages.get_mut(message) {
            change(queued);
        }
        drop(messages);
        self.changed.notify_waiters();
    }
}

impl QueuedMessage {
    fn find_next_delivery(&self) -> Option<Instant> {
        match self.state {
            MessageState::ReadyAt(at) | MessageState::InFlightUntil(at) => Some(at),
            MessageState::Acked => None,
        }
    }

    fn is_deliverable_at(&self, now: Instant) -> bool {
        self.find_next_delivery().is_some_and(|at| at <= now)
    }
}

#[async_trait]
impl InFlight for MemoryInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        self.queue
            .update(self.message, |queued| queued.state = MessageState::Acked);
        Ok(())
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        self.queue.update(self.message, |queued| {
            if let MessageState::InFlightUntil(_) = queued.state {
                queued.state = MessageState::InFlightUntil(Instant::now() + ACK_WAIT);
            }
        });
        Ok(())
    }

    async fn nack(&self, delay: Duration) -> anyhow::Result<()> {
        self.queue.update(self.message, |queued| {
            if let MessageState::InFlightUntil(_) = queued.state {
                queued.state = MessageState::ReadyAt(Instant::now() + delay);
            }
        });
        Ok(())
    }
}

pub(crate) fn build_timer_store() -> Arc<dyn VersionedStore<TimerKey, u64>> {
    Arc::new(MemoryStore::default())
}

pub(crate) fn build_pool_permit_store() -> Arc<dyn VersionedStore<PoolPermitKey, Lease>> {
    Arc::new(MemoryStore::default())
}
