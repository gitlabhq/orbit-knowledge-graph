use crate::task::TaskId;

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
