use async_trait::async_trait;

pub use crate::api::trigger::StreamEvent;

use super::queue::InFlight;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartPolicy {
    Beginning,
    New,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventConsumer {
    pub name: String,
    pub subjects: Vec<String>,
    pub max_in_flight: usize,
    pub start_from: StartPolicy,
}

pub struct EventDelivery {
    pub event: StreamEvent,
    pub delivery_count: u64,
    pub in_flight: Box<dyn InFlight>,
}

#[async_trait]
pub trait EventStream: Send + Sync {
    async fn publish(&self, event: StreamEvent) -> anyhow::Result<()>;
    async fn pull(
        &self,
        consumer: &EventConsumer,
        max: usize,
    ) -> anyhow::Result<Vec<EventDelivery>>;
    async fn wait_for_ready(&self, consumer: &EventConsumer);
}
