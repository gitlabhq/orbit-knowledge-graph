use std::time::Duration;

use async_trait::async_trait;
use serde::Serialize;

use crate::lane::Lane;
use crate::payload::{Key, Payload, Tenant};
use crate::planner::PlanError;
use crate::worker::Worker;

const DONE_SUBJECT_PREFIX: &str = "orbit.done.";

#[derive(Clone, Debug)]
pub enum Trigger {
    Cron(&'static str),
    Stream {
        subjects: &'static [&'static str],
        batch: usize,
        linger: Duration,
    },
    Done(DoneTrigger),
}

impl Trigger {
    pub fn done<W: Worker>() -> Self {
        Self::Done(DoneTrigger { worker: W::NAME })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DoneTrigger {
    worker: &'static str,
}

impl DoneTrigger {
    pub(crate) fn worker(&self) -> &'static str {
        self.worker
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamEvent {
    pub subject: String,
    pub payload: Vec<u8>,
    pub lane: Option<Lane>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventConsumer {
    pub name: String,
    pub subjects: Vec<String>,
}

pub struct PulledEvents {
    pub events: Vec<StreamEvent>,
    pub deliveries: u64,
    pub settle: Box<dyn SettleEvents>,
}

#[async_trait]
pub trait EventStream: Send + Sync {
    async fn publish(&self, event: StreamEvent) -> anyhow::Result<()>;
    async fn pull(
        &self,
        consumer: &EventConsumer,
        batch: usize,
        linger: Duration,
    ) -> anyhow::Result<PulledEvents>;
}

#[async_trait]
pub trait SettleEvents: Send + Sync {
    async fn ack(&self) -> anyhow::Result<()>;
    async fn nack(&self, delay: Duration) -> anyhow::Result<()>;
}

#[derive(Debug)]
pub enum Fired {
    Events(EventBatch),
    Manual { tenant: Tenant, keys: Vec<Key> },
    Sweep { cursor: Option<String>, tag: String },
    Cron,
}

#[derive(Debug)]
pub struct EventBatch {
    events: Vec<Event>,
    source_lane: Option<Lane>,
}

#[derive(Debug)]
struct Event {
    subject: String,
    bytes: Vec<u8>,
}

impl EventBatch {
    pub fn encode<T: Serialize>(subject: &str, payloads: &[T]) -> Result<Self, serde_json::Error> {
        let events = payloads
            .iter()
            .map(|payload| {
                Ok(Event {
                    subject: subject.to_owned(),
                    bytes: serde_json::to_vec(payload)?,
                })
            })
            .collect::<Result<_, serde_json::Error>>()?;
        Ok(Self {
            events,
            source_lane: None,
        })
    }

    pub fn decode<T: Payload>(&self) -> Result<Vec<T>, PlanError> {
        self.events
            .iter()
            .map(|event| Ok(serde_json::from_slice(&event.bytes)?))
            .collect()
    }

    pub fn outputs<W: Worker>(&self) -> Result<Vec<W::Output>, PlanError> {
        let subject = format_done_subject(W::NAME);
        self.events
            .iter()
            .filter(|event| event.subject == subject)
            .map(|event| Ok(serde_json::from_slice(&event.bytes)?))
            .collect()
    }

    pub(crate) fn from_stream(events: Vec<StreamEvent>, source_lane: Option<Lane>) -> Self {
        let events = events
            .into_iter()
            .map(|event| Event {
                subject: event.subject,
                bytes: event.payload,
            })
            .collect();
        Self {
            events,
            source_lane,
        }
    }

    pub(crate) fn source_lane(&self) -> Option<&Lane> {
        self.source_lane.as_ref()
    }
}

pub(crate) fn format_done_subject(worker: &str) -> String {
    format!("{DONE_SUBJECT_PREFIX}{worker}")
}
