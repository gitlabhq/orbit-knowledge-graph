use std::time::Duration;

use async_trait::async_trait;

use crate::lane::Lane;
use crate::task::InFlight;

const DONE_SUBJECT_PREFIX: &str = "orbit.done.";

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
    pub batch: usize,
    pub linger: Duration,
}

pub struct EventDelivery {
    pub events: Vec<StreamEvent>,
    pub delivery_count: u64,
    pub in_flight: Box<dyn InFlight>,
}

#[async_trait]
pub trait EventStream: Send + Sync {
    async fn publish(&self, event: StreamEvent) -> anyhow::Result<()>;
    async fn pull(&self, consumer: &EventConsumer) -> anyhow::Result<EventDelivery>;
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

pub(crate) fn done_subject(worker: &str) -> String {
    format!("{DONE_SUBJECT_PREFIX}{worker}")
}
