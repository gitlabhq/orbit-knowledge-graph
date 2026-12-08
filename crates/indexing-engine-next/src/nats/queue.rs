use std::collections::HashMap;
use std::time::Duration;

use anyhow::anyhow;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::stream::Stream;
use async_nats::jetstream::{self, AckKind, Message};
use async_trait::async_trait;
use futures::StreamExt;
use parking_lot::Mutex;

use super::NatsSettings;
use super::resources::{OpenedStreams, consumer_name, lane_subject, wait_until_streams_change};
use crate::api::lane::LaneId;
use crate::ports::queue::{Delivery, InFlight, TaskMessage, TaskQueue};

pub(super) struct NatsTaskQueue {
    jetstream: jetstream::Context,
    stream: Stream,
    opened: OpenedStreams,
    ack_wait: Duration,
    idle_poll: Duration,
    fetch_expires: Duration,
    stream_check: Duration,
    consumers: Mutex<HashMap<LaneId, PullConsumer>>,
}

pub(super) struct NatsInFlight {
    message: Message,
}

impl NatsInFlight {
    pub(super) fn new(message: Message) -> Self {
        Self { message }
    }
}

impl NatsTaskQueue {
    pub(super) fn new(
        jetstream: jetstream::Context,
        stream: Stream,
        opened: OpenedStreams,
        settings: &NatsSettings,
    ) -> Self {
        Self {
            jetstream,
            stream,
            opened,
            ack_wait: settings.ack_wait.get(),
            idle_poll: settings.idle_poll.get(),
            fetch_expires: settings.fetch_expires.get(),
            stream_check: settings.stream_check.get(),
            consumers: Mutex::new(HashMap::new()),
        }
    }

    async fn find_or_create_consumer(&self, lane: &LaneId) -> anyhow::Result<PullConsumer> {
        if let Some(consumer) = self.consumers.lock().get(lane) {
            return Ok(consumer.clone());
        }
        let durable = consumer_name(lane);
        let config = pull::Config {
            durable_name: Some(durable.clone()),
            filter_subject: lane_subject(lane),
            ack_policy: AckPolicy::Explicit,
            ack_wait: self.ack_wait,
            ..Default::default()
        };
        let consumer = self.stream.create_consumer(config).await?;
        self.consumers.lock().insert(lane.clone(), consumer.clone());
        Ok(consumer)
    }
}

#[async_trait]
impl TaskQueue for NatsTaskQueue {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        let lane = LaneId::new(message.worker.clone(), message.lane.clone());
        let payload = serde_json::to_vec(&message)?;
        let publish = PublishMessage::build()
            .payload(payload.into())
            .message_id(format!("{}-{}", message.task.as_uuid(), message.moves));
        self.jetstream
            .send_publish(lane_subject(&lane), publish)
            .await?
            .await?;
        Ok(())
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        let consumer = self.find_or_create_consumer(lane).await?;
        let mut batch = consumer
            .fetch()
            .max_messages(max)
            .expires(self.fetch_expires)
            .messages()
            .await
            .map_err(|error| anyhow!(error))?;
        let mut deliveries = Vec::new();
        while let Some(message) = batch.next().await {
            let message = message.map_err(|error| anyhow!(error))?;
            let (task, delivery_count) = match decode_delivery(&message) {
                Ok(decoded) => decoded,
                Err(error) => {
                    drop_undecodable_message(lane, &message, &error).await;
                    continue;
                }
            };
            deliveries.push(Delivery {
                message: task,
                in_flight: Box::new(NatsInFlight::new(message)),
                delivery_count,
            });
        }
        Ok(deliveries)
    }

    async fn wait_for_ready(&self, _lane: &LaneId) {
        tokio::time::sleep(self.idle_poll).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        wait_until_streams_change(&self.jetstream, self.opened, self.stream_check).await
    }
}

#[async_trait]
impl InFlight for NatsInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        self.message
            .double_ack()
            .await
            .map_err(|error| anyhow!(error))
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        self.message
            .ack_with(AckKind::Progress)
            .await
            .map_err(|error| anyhow!(error))
    }

    async fn nack(&self, delay: Duration) -> anyhow::Result<()> {
        self.message
            .ack_with(AckKind::Nak(Some(delay)))
            .await
            .map_err(|error| anyhow!(error))
    }
}

fn decode_delivery(message: &Message) -> anyhow::Result<(TaskMessage, u64)> {
    let task = serde_json::from_slice::<TaskMessage>(&message.payload)?;
    let info = message.info().map_err(|error| anyhow!(error))?;
    Ok((task, info.delivered.unsigned_abs()))
}

async fn drop_undecodable_message(lane: &LaneId, message: &Message, error: &anyhow::Error) {
    let error_message = format!("the lane {lane} held a message that is no task: {error}");
    orbit_log_fields::warn!(
        safe(TASK) = lane.worker(),
        safe(ERROR_TYPE) = "undecodable_task",
        expanded(ERROR_MESSAGE) = error_message.as_str(),
        "the task queue dropped a message that is no task"
    );
    if let Err(error) = message.ack_with(AckKind::Term).await {
        let error_message = format!("{error}");
        orbit_log_fields::warn!(
            safe(TASK) = lane.worker(),
            safe(ERROR_TYPE) = "term_failed",
            expanded(ERROR_MESSAGE) = error_message.as_str(),
            "the task queue could not end a message that is no task"
        );
    }
}
