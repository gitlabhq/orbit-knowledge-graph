use std::time::Duration;

use async_trait::async_trait;

pub use crate::api::trigger::StreamEvent;

use super::queue::InFlight;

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
