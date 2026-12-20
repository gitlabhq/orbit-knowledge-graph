use std::collections::HashMap;
use std::time::Duration;

use anyhow::anyhow;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::stream::Stream;
use async_nats::jetstream::{self, Message};
use async_trait::async_trait;
use parking_lot::Mutex;

use super::NatsSettings;
use super::pull::{PullFailure, pull_batch};
use super::resources::{OpenedStreams, consumer_name, lane_subject, wait_until_streams_change};
use crate::api::lane::LaneId;
use crate::ports::queue::{Delivery, TaskMessage, TaskQueue};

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
            durable_name: Some(durable),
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
        let pulled = pull_batch(
            &self.consumers,
            lane,
            consumer,
            max,
            self.fetch_expires,
            decode_delivery,
            |failure| match failure {
                PullFailure::Undecodable(error) => log_undecodable_task(lane, error),
                PullFailure::TermFailed(error) => log_term_task_error(lane, error),
            },
        )
        .await?;
        Ok(pulled
            .into_iter()
            .map(|item| Delivery {
                message: item.value,
                in_flight: item.in_flight,
                delivery_count: item.delivery_count,
            })
            .collect())
    }

    async fn wait_for_ready(&self, _lane: &LaneId) {
        tokio::time::sleep(self.idle_poll).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        wait_until_streams_change(&self.jetstream, self.opened, self.stream_check).await
    }
}

fn decode_delivery(message: &Message) -> anyhow::Result<(TaskMessage, u64)> {
    let task = serde_json::from_slice::<TaskMessage>(&message.payload)?;
    let info = message.info().map_err(|error| anyhow!(error))?;
    Ok((task, info.delivered.unsigned_abs()))
}

fn log_undecodable_task(lane: &LaneId, error: &anyhow::Error) {
    let error_message = format!("the lane {lane} held a message that is no task: {error}");
    orbit_log_fields::warn!(
        safe(TASK) = lane.worker(),
        safe(ERROR_TYPE) = "undecodable_task",
        expanded(ERROR_MESSAGE) = error_message.as_str(),
        "the task queue dropped a message that is no task"
    );
}

fn log_term_task_error(lane: &LaneId, error: &str) {
    orbit_log_fields::warn!(
        safe(TASK) = lane.worker(),
        safe(LANE) = lane.lane().as_str(),
        safe(ERROR_TYPE) = "term_failed",
        expanded(ERROR_MESSAGE) = error,
        "JetStream could not terminate an undecodable task"
    );
}
