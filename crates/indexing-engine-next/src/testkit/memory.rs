use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::api::config::MAX_TASK_AGE;
use crate::api::lane::LaneId;
use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::dead_letter::{DEAD_LETTER_DUPLICATE_WINDOW, DeadLetter, DeadLetterQueue};
use crate::ports::queue::{Delivery, InFlight, TaskMessage, TaskQueue};
use crate::ports::store::{DeleteOutcome, KeyValueStore, Revision, Versioned, WriteOutcome};
use crate::protocol::lease::LeaseRules;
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
    started_at: Instant,
    state: Arc<MemoryKeyValueStore>,
    expiring: Arc<MemoryKeyValueStore>,
    dead_letters: Arc<MemoryDeadLetterQueue>,
    ledger: Arc<MemoryLedger>,
    events: MemoryEventStream,
    queue: Arc<QueueState>,
}

#[derive(Default)]
pub(crate) struct MemoryDeadLetterQueue {
    letters: Mutex<Vec<(Instant, DeadLetter)>>,
}

struct MemoryClock {
    started_at: Instant,
}

#[derive(Default)]
pub(crate) struct MemoryKeyValueStore {
    entries: Mutex<StoreState>,
    expire_after: Option<Duration>,
}

#[derive(Default)]
struct StoreState {
    last_revision: u64,
    entries: HashMap<String, StoredEntry>,
}

struct StoredEntry {
    versioned: Versioned<Bytes>,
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

impl Default for MemoryBackend {
    fn default() -> Self {
        let state = Arc::new(MemoryKeyValueStore::default());
        let expiring = Arc::new(MemoryKeyValueStore::expiring_after(MAX_TASK_AGE));
        let queue = Arc::new(QueueState::default());
        let dead_letters = Arc::new(MemoryDeadLetterQueue::default());
        let ledger = Arc::new(MemoryLedger::default());
        let events = MemoryEventStream::default();
        let started_at = Instant::now();
        let backend = Backend {
            clock: Arc::new(MemoryClock { started_at }),
            queue: Arc::new(MemoryQueue {
                state: Arc::clone(&queue),
            }),
            dead_letters: Arc::clone(&dead_letters) as Arc<dyn DeadLetterQueue>,
            state: Arc::clone(&state) as Arc<dyn KeyValueStore>,
            expiring: Arc::clone(&expiring) as Arc<dyn KeyValueStore>,
            events: Arc::new(events.clone()),
            lease_rules: LEASE_RULES,
        };
        Self {
            backend,
            started_at,
            state,
            expiring,
            dead_letters,
            ledger,
            events,
            queue,
        }
    }
}

impl MemoryBackend {
    pub fn backend(&self) -> Backend {
        self.backend.clone()
    }

    pub(crate) fn elapsed_clock(&self) -> Arc<dyn Fn() -> Duration + Send + Sync> {
        let started_at = self.started_at;
        Arc::new(move || started_at.elapsed())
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
        self.state.wipe();
        self.expiring.wipe();
        self.queue.messages.lock().clear();
        self.dead_letters.clear();
    }

    pub fn list_dead_letters(&self) -> Vec<DeadLetter> {
        self.dead_letters.list()
    }

    pub fn count_progress_entries(&self) -> usize {
        self.expiring.count_live_with_prefix("progress.")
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

impl MemoryKeyValueStore {
    fn expiring_after(expire_after: Duration) -> Self {
        Self {
            expire_after: Some(expire_after),
            ..Self::default()
        }
    }

    pub(crate) fn wipe(&self) {
        let mut state = self.entries.lock();
        state.last_revision = 0;
        state.entries.clear();
    }

    fn count_live_with_prefix(&self, prefix: &str) -> usize {
        let state = self.entries.lock();
        let now = Instant::now();
        state
            .entries
            .iter()
            .filter(|(key, entry)| key.starts_with(prefix) && entry.read_at(now).value.is_some())
            .count()
    }
}

impl StoredEntry {
    fn read_at(&self, now: Instant) -> Versioned<Bytes> {
        match self.expires_at {
            Some(expires_at) if expires_at <= now => Versioned::absent(),
            _ => self.versioned.clone(),
        }
    }
}

impl StoreState {
    fn read(&self, key: &str) -> Versioned<Bytes> {
        match self.entries.get(key) {
            Some(entry) => entry.read_at(Instant::now()),
            None => Versioned::absent(),
        }
    }

    fn replace_if_current(
        &mut self,
        key: &str,
        expected: Revision,
        value: Option<Bytes>,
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
        self.entries.insert(key.to_owned(), entry);
        Some(revision)
    }
}

#[async_trait]
impl KeyValueStore for MemoryKeyValueStore {
    async fn read(&self, key: &str) -> anyhow::Result<Versioned<Bytes>> {
        Ok(self.entries.lock().read(key))
    }

    async fn write(
        &self,
        key: &str,
        expected: Revision,
        value: Bytes,
    ) -> anyhow::Result<WriteOutcome> {
        let written =
            self.entries
                .lock()
                .replace_if_current(key, expected, Some(value), self.expire_after);
        Ok(match written {
            Some(revision) => WriteOutcome::Written(revision),
            None => WriteOutcome::Conflict,
        })
    }

    async fn delete(&self, key: &str, expected: Revision) -> anyhow::Result<DeleteOutcome> {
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
                    queue: Arc::clone(&self.state),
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
impl MemoryDeadLetterQueue {
    pub(crate) fn list(&self) -> Vec<DeadLetter> {
        self.letters
            .lock()
            .iter()
            .map(|(_, letter)| letter.clone())
            .collect()
    }

    pub(crate) fn clear(&self) {
        self.letters.lock().clear();
    }
}

#[async_trait]
impl DeadLetterQueue for MemoryDeadLetterQueue {
    async fn publish(&self, letter: DeadLetter) -> anyhow::Result<()> {
        let now = Instant::now();
        let mut letters = self.letters.lock();
        if letters.iter().any(|(published_at, stored)| {
            stored.task == letter.task
                && now.saturating_duration_since(*published_at) < DEAD_LETTER_DUPLICATE_WINDOW
        }) {
            return Ok(());
        }
        letters.push((now, letter));
        Ok(())
    }
}
