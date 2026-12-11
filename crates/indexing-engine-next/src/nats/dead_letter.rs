use async_nats::jetstream;
use async_nats::jetstream::message::PublishMessage;
use async_trait::async_trait;

use super::resources::dead_letter_subject;
use crate::api::lane::LaneId;
use crate::ports::dead_letter::{DeadLetter, DeadLetterQueue};

pub(super) struct NatsDeadLetterQueue {
    jetstream: jetstream::Context,
}

impl NatsDeadLetterQueue {
    pub(super) fn new(jetstream: jetstream::Context) -> Self {
        Self { jetstream }
    }
}

#[async_trait]
impl DeadLetterQueue for NatsDeadLetterQueue {
    async fn publish(&self, letter: DeadLetter) -> anyhow::Result<()> {
        let lane = LaneId::new(letter.worker.clone(), letter.lane.clone());
        let payload = serde_json::to_vec(&letter)?;
        let publish = PublishMessage::build()
            .payload(payload.into())
            .message_id(letter.task.as_uuid().to_string());
        self.jetstream
            .send_publish(dead_letter_subject(&lane), publish)
            .await?
            .await?;
        Ok(())
    }
}
