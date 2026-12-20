use std::time::Duration;

use serde::Serialize;

use super::lane::Lane;
use super::payload::{Key, Payload, Tenant};
use super::worker::Worker;

const DONE_SUBJECT_PREFIX: &str = "orbit.done.";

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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamEvent {
    pub subject: String,
    pub payload: Vec<u8>,
    pub lane: Option<Lane>,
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
}

impl DoneTrigger {
    pub(crate) fn worker(&self) -> &'static str {
        self.worker
    }
}

impl StreamEvent {
    pub(crate) fn done(worker: &str, output: Vec<u8>, lane: Lane) -> Self {
        Self {
            subject: done_subject(worker),
            payload: output,
            lane: Some(lane),
        }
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

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn is_done(&self) -> bool {
        self.events
            .first()
            .is_some_and(|event| event.subject.starts_with("orbit.done."))
    }

    pub(crate) fn source_lane(&self) -> Option<&Lane> {
        self.source_lane.as_ref()
    }
}

pub(crate) fn done_subject(worker: &str) -> String {
    format!("{DONE_SUBJECT_PREFIX}{worker}")
}
