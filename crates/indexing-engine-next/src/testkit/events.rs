use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::time::Instant;

use crate::ports::events::{EventConsumer, EventDelivery, EventStream, StreamEvent};
use crate::ports::queue::InFlight;

#[derive(Clone, Default)]
pub struct MemoryEventStream {
    shared: Arc<SharedLog>,
}

#[derive(Default)]
struct SharedLog {
    log: Mutex<EventLog>,
    changed: Notify,
}

#[derive(Default)]
struct EventLog {
    events: Vec<StreamEvent>,
    consumers: HashMap<String, ConsumerCursor>,
}

#[derive(Default)]
struct ConsumerCursor {
    subjects: Vec<String>,
    next: usize,
    held: Option<HeldBatch>,
}

struct HeldBatch {
    indexes: Vec<usize>,
    deliveries: u64,
    redeliver_at: Option<Instant>,
}

struct MemoryEventsInFlight {
    shared: Arc<SharedLog>,
    consumer: String,
}

enum HeldState {
    Free,
    Due {
        indexes: Vec<usize>,
        deliveries: u64,
    },
    Waiting(Option<Instant>),
}

enum NextPull {
    Ready(Vec<StreamEvent>, u64),
    WaitUntil(Option<Instant>),
}

impl MemoryEventStream {
    pub fn is_idle(&self, consumers: &[EventConsumer]) -> bool {
        let log = self.shared.log.lock();
        consumers
            .iter()
            .all(|consumer| match log.consumers.get(&consumer.name) {
                Some(cursor) => cursor.held.is_none() && log.find_ready(cursor).is_empty(),
                None => !log
                    .events
                    .iter()
                    .any(|event| matches_any(&consumer.subjects, &event.subject)),
            })
    }

    pub fn changed(&self) -> Notified<'_> {
        self.shared.changed.notified()
    }

    fn take_next_pull(
        &self,
        consumer: &EventConsumer,
        first_seen: &mut Option<Instant>,
    ) -> (NextPull, bool) {
        let now = Instant::now();
        let mut log = self.shared.log.lock();
        let registered = log.register(consumer);

        match log.check_held_batch(&consumer.name, now) {
            HeldState::Due {
                indexes,
                deliveries,
            } => return (NextPull::Ready(log.copy_events(&indexes), deliveries), true),
            HeldState::Waiting(at) => return (NextPull::WaitUntil(at), registered),
            HeldState::Free => {}
        }

        let ready = log.find_ready(&log.consumers[&consumer.name]);
        if ready.is_empty() {
            return (NextPull::WaitUntil(None), registered);
        }
        let seen = *first_seen.get_or_insert(now);
        let linger_ends = seen + consumer.linger;
        if ready.len() < consumer.batch && now < linger_ends {
            return (NextPull::WaitUntil(Some(linger_ends)), registered);
        }

        let indexes: Vec<usize> = ready.into_iter().take(consumer.batch).collect();
        log.hold_batch(&consumer.name, &indexes);
        (NextPull::Ready(log.copy_events(&indexes), 1), true)
    }
}

impl EventLog {
    fn register(&mut self, consumer: &EventConsumer) -> bool {
        if self.consumers.contains_key(&consumer.name) {
            return false;
        }
        let cursor = ConsumerCursor {
            subjects: consumer.subjects.clone(),
            ..ConsumerCursor::default()
        };
        self.consumers.insert(consumer.name.clone(), cursor);
        true
    }

    fn check_held_batch(&mut self, consumer: &str, now: Instant) -> HeldState {
        let Some(held) = self
            .consumers
            .get_mut(consumer)
            .and_then(|cursor| cursor.held.as_mut())
        else {
            return HeldState::Free;
        };
        match held.redeliver_at {
            Some(at) if at <= now => {
                held.redeliver_at = None;
                held.deliveries += 1;
                HeldState::Due {
                    indexes: held.indexes.clone(),
                    deliveries: held.deliveries,
                }
            }
            waiting => HeldState::Waiting(waiting),
        }
    }

    fn find_ready(&self, cursor: &ConsumerCursor) -> Vec<usize> {
        (cursor.next..self.events.len())
            .filter(|index| matches_any(&cursor.subjects, &self.events[*index].subject))
            .collect()
    }

    fn hold_batch(&mut self, consumer: &str, indexes: &[usize]) {
        let Some(cursor) = self.consumers.get_mut(consumer) else {
            return;
        };
        if let Some(last) = indexes.last() {
            cursor.next = last + 1;
        }
        cursor.held = Some(HeldBatch {
            indexes: indexes.to_vec(),
            deliveries: 1,
            redeliver_at: None,
        });
    }

    fn copy_events(&self, indexes: &[usize]) -> Vec<StreamEvent> {
        indexes
            .iter()
            .map(|index| self.events[*index].clone())
            .collect()
    }

    fn release_batch(&mut self, consumer: &str) {
        if let Some(cursor) = self.consumers.get_mut(consumer) {
            cursor.held = None;
        }
    }

    fn delay_batch(&mut self, consumer: &str, redeliver_at: Instant) {
        if let Some(held) = self
            .consumers
            .get_mut(consumer)
            .and_then(|cursor| cursor.held.as_mut())
        {
            held.redeliver_at = Some(redeliver_at);
        }
    }
}

#[async_trait]
impl EventStream for MemoryEventStream {
    async fn publish(&self, event: StreamEvent) -> anyhow::Result<()> {
        self.shared.log.lock().events.push(event);
        self.shared.changed.notify_waiters();
        Ok(())
    }

    async fn pull(&self, consumer: &EventConsumer) -> anyhow::Result<EventDelivery> {
        let mut first_seen = None;
        loop {
            let changed = self.shared.changed.notified();
            let (next, state_changed) = self.take_next_pull(consumer, &mut first_seen);
            if state_changed {
                self.shared.changed.notify_waiters();
            }

            match next {
                NextPull::Ready(events, delivery_count) => {
                    let in_flight = MemoryEventsInFlight {
                        shared: Arc::clone(&self.shared),
                        consumer: consumer.name.clone(),
                    };
                    return Ok(EventDelivery {
                        events,
                        delivery_count,
                        in_flight: Box::new(in_flight),
                    });
                }
                NextPull::WaitUntil(Some(at)) => {
                    tokio::select! {
                        () = tokio::time::sleep_until(at) => {}
                        () = changed => {}
                    }
                }
                NextPull::WaitUntil(None) => changed.await,
            }
        }
    }
}

#[async_trait]
impl InFlight for MemoryEventsInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        self.shared.log.lock().release_batch(&self.consumer);
        self.shared.changed.notify_waiters();
        Ok(())
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn nack(&self, delay: Duration) -> anyhow::Result<()> {
        let redeliver_at = Instant::now() + delay;
        self.shared
            .log
            .lock()
            .delay_batch(&self.consumer, redeliver_at);
        self.shared.changed.notify_waiters();
        Ok(())
    }
}

fn matches_any(filters: &[String], subject: &str) -> bool {
    filters
        .iter()
        .any(|filter| matches_subject(filter, subject))
}

fn matches_subject(filter: &str, subject: &str) -> bool {
    let mut tokens = subject.split('.');
    for part in filter.split('.') {
        match (part, tokens.next()) {
            (">", Some(_)) => return true,
            ("*", Some(_)) => {}
            (part, Some(token)) if part == token => {}
            _ => return false,
        }
    }
    tokens.next().is_none()
}
