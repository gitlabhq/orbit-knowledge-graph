use std::time::Duration;

use serde::Serialize;

use crate::lane::Lane;
use crate::payload::{Key, Payload, Tenant};
use crate::stream::{EventConsumer, StreamEvent, done_subject};
use crate::worker::Worker;

const DONE_BATCH: usize = 100;

#[derive(Clone, Debug)]
pub enum Trigger {
    Timer(&'static str),
    Stream {
        subjects: &'static [&'static str],
        batch: usize,
        linger: Duration,
    },
    Done(DoneTrigger),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TimerKey {
    pub planner: String,
    pub timer: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DoneTrigger {
    worker: &'static str,
}

#[derive(Debug)]
pub enum Fired {
    Events(EventBatch),
    Manual { tenant: Tenant, keys: Vec<Key> },
    Sweep { cursor: Option<String>, tag: String },
    Timer(&'static str),
}

#[derive(Debug)]
pub struct EventBatch {
    events: Vec<StreamEvent>,
    source_lane: Option<Lane>,
}

impl Trigger {
    pub fn done<W: Worker>() -> Self {
        Self::Done(DoneTrigger { worker: W::NAME })
    }

    pub(crate) fn event_consumer(&self, name: String) -> Option<EventConsumer> {
        match self {
            Trigger::Stream {
                subjects,
                batch,
                linger,
            } => Some(EventConsumer {
                name,
                subjects: subjects.iter().map(ToString::to_string).collect(),
                batch: *batch,
                linger: *linger,
            }),
            Trigger::Done(done) => Some(EventConsumer {
                name,
                subjects: vec![done_subject(done.worker)],
                batch: DONE_BATCH,
                linger: Duration::ZERO,
            }),
            Trigger::Timer(_) => None,
        }
    }
}

impl DoneTrigger {
    pub(crate) fn worker(&self) -> &'static str {
        self.worker
    }
}

impl EventBatch {
    pub fn encode<T: Serialize>(subject: &str, payloads: &[T]) -> Result<Self, serde_json::Error> {
        let mut events = Vec::new();
        for payload in payloads {
            events.push(StreamEvent {
                subject: subject.to_owned(),
                payload: serde_json::to_vec(payload)?,
                lane: None,
            });
        }
        Ok(Self {
            events,
            source_lane: None,
        })
    }

    pub fn decode<T: Payload>(&self) -> Result<Vec<T>, serde_json::Error> {
        self.events
            .iter()
            .map(|event| serde_json::from_slice(&event.payload))
            .collect()
    }

    pub fn payloads(&self) -> impl Iterator<Item = &[u8]> {
        self.events.iter().map(|event| event.payload.as_slice())
    }

    pub fn outputs<W: Worker>(&self) -> Result<Vec<W::Output>, serde_json::Error> {
        let subject = done_subject(W::NAME);
        self.events
            .iter()
            .filter(|event| event.subject == subject)
            .map(|event| serde_json::from_slice(&event.payload))
            .collect()
    }

    pub(crate) fn from_lane(events: Vec<StreamEvent>, source_lane: Option<Lane>) -> Self {
        Self {
            events,
            source_lane,
        }
    }

    pub(crate) fn source_lane(&self) -> Option<&Lane> {
        self.source_lane.as_ref()
    }
}
