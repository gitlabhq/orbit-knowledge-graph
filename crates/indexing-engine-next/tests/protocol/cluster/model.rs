use std::time::{Duration, SystemTime, UNIX_EPOCH};

use indexing_engine_next::TaskId;
use indexing_engine_next::backend::{Revision, Versioned};

#[derive(Clone, Copy, Debug)]
pub struct FaultBudget {
    pub stalls: usize,
    pub crashes: usize,
    pub wipes: usize,
    pub duplicates: usize,
    pub losses: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageState {
    Ready,
    Inflight,
    Acked,
    Lost,
}

#[derive(Clone, Debug)]
pub struct BrokerMessage {
    pub task: TaskId,
    pub deliveries: u64,
    pub state: MessageState,
    pub deadline: u64,
    pub consumer: Option<usize>,
}

impl BrokerMessage {
    fn is_live(&self) -> bool {
        matches!(self.state, MessageState::Ready | MessageState::Inflight)
    }
}

#[derive(Clone, Debug)]
pub struct SimulatedBroker {
    ack_wait: u64,
    messages: Vec<BrokerMessage>,
}

impl SimulatedBroker {
    pub fn new(ack_wait: u64) -> Self {
        Self {
            ack_wait,
            messages: Vec::new(),
        }
    }

    pub fn messages(&self) -> &[BrokerMessage] {
        &self.messages
    }

    pub fn has_live_message(&self, task: TaskId) -> bool {
        self.messages
            .iter()
            .any(|message| message.task == task && message.is_live())
    }

    pub fn is_done(&self, task: TaskId) -> bool {
        self.messages
            .iter()
            .any(|message| message.task == task && message.state == MessageState::Acked)
    }

    pub fn live_tasks(&self) -> impl Iterator<Item = TaskId> + '_ {
        self.messages
            .iter()
            .filter(|message| message.is_live())
            .map(|message| message.task)
    }

    pub fn ready_messages(&self) -> impl Iterator<Item = usize> + '_ {
        self.messages
            .iter()
            .enumerate()
            .filter(|(_, message)| message.state == MessageState::Ready)
            .map(|(index, _)| index)
    }

    pub fn expired_messages(&self, now: u64) -> impl Iterator<Item = usize> + '_ {
        self.messages
            .iter()
            .enumerate()
            .filter(move |(_, message)| {
                message.state == MessageState::Inflight && now >= message.deadline
            })
            .map(|(index, _)| index)
    }

    pub fn publish(&mut self, task: TaskId) {
        if self.has_live_message(task) {
            return;
        }
        self.messages.push(BrokerMessage {
            task,
            deliveries: 0,
            state: MessageState::Ready,
            deadline: 0,
            consumer: None,
        });
    }

    pub fn deliver(&mut self, message: usize, consumer: usize, now: u64) -> TaskId {
        let delivered = &mut self.messages[message];
        delivered.state = MessageState::Inflight;
        delivered.consumer = Some(consumer);
        delivered.deadline = now + self.ack_wait;
        delivered.deliveries += 1;
        delivered.task
    }

    pub fn redeliver(&mut self, message: usize) {
        self.messages[message].state = MessageState::Ready;
        self.messages[message].consumer = None;
    }

    pub fn ack_progress(&mut self, message: usize, consumer: usize, now: u64) {
        let held = &mut self.messages[message];
        if held.state == MessageState::Inflight && held.consumer == Some(consumer) {
            held.deadline = now + self.ack_wait;
        }
    }

    pub fn nack(&mut self, message: usize, redeliver_at: u64) {
        let held = &mut self.messages[message];
        if held.state == MessageState::Inflight {
            held.consumer = None;
            held.deadline = redeliver_at;
        }
    }

    pub fn ack(&mut self, message: usize) {
        if self.messages[message].state != MessageState::Lost {
            self.messages[message].state = MessageState::Acked;
        }
    }

    pub fn duplicate(&mut self, message: usize) {
        let task = self.messages[message].task;
        self.messages.push(BrokerMessage {
            task,
            deliveries: 0,
            state: MessageState::Ready,
            deadline: 0,
            consumer: None,
        });
    }

    pub fn lose(&mut self, message: usize) {
        if self.messages[message].is_live() {
            self.messages[message].state = MessageState::Lost;
        }
    }

    pub fn wipe(&mut self) {
        for message in 0..self.messages.len() {
            self.lose(message);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RevisionConflict {
    pub current: Revision,
}

#[derive(Clone, Debug)]
pub struct SimulatedKeyValue<V> {
    value: Option<V>,
    revision: Revision,
}

impl<V> Default for SimulatedKeyValue<V> {
    fn default() -> Self {
        Self {
            value: None,
            revision: Revision(0),
        }
    }
}

impl<V> SimulatedKeyValue<V> {
    pub fn get(&self) -> Option<&V> {
        self.value.as_ref()
    }

    pub fn revision(&self) -> Revision {
        self.revision
    }

    pub fn put(
        &mut self,
        expected: Revision,
        value: Option<V>,
    ) -> Result<Revision, RevisionConflict> {
        if expected != self.revision {
            return Err(RevisionConflict {
                current: self.revision,
            });
        }
        self.revision = Revision(self.revision.0 + 1);
        self.value = value;
        Ok(self.revision)
    }

    pub fn wipe(&mut self) {
        self.value = None;
        self.revision = Revision(0);
    }
}

impl<V: Clone> SimulatedKeyValue<V> {
    pub fn entry(&self) -> Versioned<V> {
        Versioned {
            value: self.value.clone(),
            revision: self.revision,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TickClock {
    tick: Duration,
    now: u64,
}

impl TickClock {
    pub fn new(tick: Duration) -> Self {
        Self { tick, now: 0 }
    }

    pub fn ticks(&self) -> u64 {
        self.now
    }

    pub fn advance(&mut self) {
        self.now += 1;
    }

    pub fn local_now(&self, skew_ticks: u64) -> SystemTime {
        self.time_at(self.now + skew_ticks)
    }

    pub fn time_at(&self, ticks: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.tick_millis() * ticks)
    }

    pub fn ticks_at(&self, time: SystemTime) -> u64 {
        let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or_default();
        u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX) / self.tick_millis()
    }

    fn tick_millis(&self) -> u64 {
        u64::try_from(self.tick.as_millis())
            .unwrap_or(u64::MAX)
            .max(1)
    }
}
