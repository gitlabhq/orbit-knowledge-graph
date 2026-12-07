use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::time::Instant;

use crate::ports::events::{EventConsumer, EventDelivery, EventStream, StartPolicy, StreamEvent};
use crate::ports::queue::InFlight;

const ACK_WAIT: Duration = Duration::from_secs(30);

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

struct ConsumerCursor {
    subjects: Vec<String>,
    max_in_flight: usize,
    next: usize,
    pending: Vec<PendingEvent>,
}

struct PendingEvent {
    event_index: usize,
    state: DeliveryState,
    deliveries: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DeliveryState {
    ReadyAt(Instant),
    InFlightUntil(Instant),
    Acked,
}

struct MemoryEventInFlight {
    shared: Arc<SharedLog>,
    consumer: String,
    pending_index: usize,
}

impl MemoryEventStream {
    pub fn register(&self, consumer: &EventConsumer) {
        if self.shared.log.lock().register(consumer) {
            self.shared.changed.notify_waiters();
        }
    }

    pub fn is_idle(&self, consumers: &[EventConsumer]) -> bool {
        let log = self.shared.log.lock();
        consumers
            .iter()
            .all(|consumer| match log.consumers.get(&consumer.name) {
                Some(cursor) => {
                    cursor
                        .pending
                        .iter()
                        .all(|entry| entry.state == DeliveryState::Acked)
                        && !log.has_unseen_matching(cursor)
                }
                None => !log
                    .events
                    .iter()
                    .any(|event| matches_any(&consumer.subjects, &event.subject)),
            })
    }

    pub fn changed(&self) -> Notified<'_> {
        self.shared.changed.notified()
    }
}

impl EventLog {
    fn register(&mut self, consumer: &EventConsumer) -> bool {
        if self.consumers.contains_key(&consumer.name) {
            return false;
        }
        let next = match consumer.start_from {
            StartPolicy::Beginning => 0,
            StartPolicy::New => self.events.len(),
        };
        let cursor = ConsumerCursor {
            subjects: consumer.subjects.clone(),
            max_in_flight: consumer.max_in_flight,
            next,
            pending: Vec::new(),
        };
        self.consumers.insert(consumer.name.clone(), cursor);
        true
    }

    fn has_unseen_matching(&self, cursor: &ConsumerCursor) -> bool {
        self.events[cursor.next..]
            .iter()
            .any(|event| matches_any(&cursor.subjects, &event.subject))
    }

    fn find_next_ready(&self, consumer: &EventConsumer, now: Instant) -> Option<Instant> {
        let cursor = self.consumers.get(&consumer.name)?;
        let in_flight = cursor.count_in_flight(now);
        if in_flight >= cursor.max_in_flight {
            return cursor
                .pending
                .iter()
                .filter_map(|entry| match entry.state {
                    DeliveryState::InFlightUntil(at) => Some(at),
                    DeliveryState::ReadyAt(_) | DeliveryState::Acked => None,
                })
                .min();
        }
        let earliest_pending = cursor
            .pending
            .iter()
            .filter_map(PendingEvent::next_delivery)
            .min();
        if self.has_unseen_matching(cursor) {
            return Some(earliest_pending.map_or(now, |at| at.min(now)));
        }
        earliest_pending
    }
}

impl ConsumerCursor {
    fn count_in_flight(&self, now: Instant) -> usize {
        self.pending
            .iter()
            .filter(|entry| matches!(entry.state, DeliveryState::InFlightUntil(at) if at > now))
            .count()
    }
}

impl PendingEvent {
    fn next_delivery(&self) -> Option<Instant> {
        match self.state {
            DeliveryState::ReadyAt(at) | DeliveryState::InFlightUntil(at) => Some(at),
            DeliveryState::Acked => None,
        }
    }

    fn is_deliverable_at(&self, now: Instant) -> bool {
        self.next_delivery().is_some_and(|at| at <= now)
    }
}

impl SharedLog {
    fn update(&self, consumer: &str, pending_index: usize, change: impl FnOnce(&mut PendingEvent)) {
        let mut log = self.log.lock();
        if let Some(entry) = log
            .consumers
            .get_mut(consumer)
            .and_then(|cursor| cursor.pending.get_mut(pending_index))
        {
            change(entry);
        }
        drop(log);
        self.changed.notify_waiters();
    }
}

#[async_trait]
impl EventStream for MemoryEventStream {
    async fn publish(&self, event: StreamEvent) -> anyhow::Result<()> {
        self.shared.log.lock().events.push(event);
        self.shared.changed.notify_waiters();
        Ok(())
    }

    async fn pull(
        &self,
        consumer: &EventConsumer,
        max: usize,
    ) -> anyhow::Result<Vec<EventDelivery>> {
        let now = Instant::now();
        let mut log = self.shared.log.lock();
        let registered = log.register(consumer);
        let mut claimed = Vec::new();
        {
            let EventLog { events, consumers } = &mut *log;
            let Some(cursor) = consumers.get_mut(&consumer.name) else {
                return Ok(Vec::new());
            };
            let in_flight = cursor.count_in_flight(now);
            let limit = max.min(cursor.max_in_flight.saturating_sub(in_flight));

            for (pending_index, entry) in cursor.pending.iter_mut().enumerate() {
                if claimed.len() == limit {
                    break;
                }
                if !entry.is_deliverable_at(now) {
                    continue;
                }
                entry.state = DeliveryState::InFlightUntil(now + ACK_WAIT);
                entry.deliveries += 1;
                claimed.push((
                    events[entry.event_index].clone(),
                    entry.deliveries,
                    pending_index,
                ));
            }

            while claimed.len() < limit && cursor.next < events.len() {
                let event_index = cursor.next;
                cursor.next += 1;
                if !matches_any(&cursor.subjects, &events[event_index].subject) {
                    continue;
                }
                let pending_index = cursor.pending.len();
                cursor.pending.push(PendingEvent {
                    event_index,
                    state: DeliveryState::InFlightUntil(now + ACK_WAIT),
                    deliveries: 1,
                });
                claimed.push((events[event_index].clone(), 1, pending_index));
            }
        }
        drop(log);
        if registered || !claimed.is_empty() {
            self.shared.changed.notify_waiters();
        }

        Ok(claimed
            .into_iter()
            .map(|(event, delivery_count, pending_index)| EventDelivery {
                event,
                delivery_count,
                in_flight: Box::new(MemoryEventInFlight {
                    shared: Arc::clone(&self.shared),
                    consumer: consumer.name.clone(),
                    pending_index,
                }),
            })
            .collect())
    }

    async fn wait_for_ready(&self, consumer: &EventConsumer) {
        loop {
            let changed = self.shared.changed.notified();
            let next = {
                let mut log = self.shared.log.lock();
                log.register(consumer);
                log.find_next_ready(consumer, Instant::now())
            };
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
}

#[async_trait]
impl InFlight for MemoryEventInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        self.shared
            .update(&self.consumer, self.pending_index, |entry| {
                entry.state = DeliveryState::Acked;
            });
        Ok(())
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        self.shared
            .update(&self.consumer, self.pending_index, |entry| {
                if let DeliveryState::InFlightUntil(_) = entry.state {
                    entry.state = DeliveryState::InFlightUntil(Instant::now() + ACK_WAIT);
                }
            });
        Ok(())
    }

    async fn nack(&self, delay: Duration) -> anyhow::Result<()> {
        self.shared
            .update(&self.consumer, self.pending_index, |entry| {
                if let DeliveryState::InFlightUntil(_) = entry.state {
                    entry.state = DeliveryState::ReadyAt(Instant::now() + delay);
                }
            });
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
