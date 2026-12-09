use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use async_nats::HeaderMap;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull};
use async_nats::jetstream::{self, Message};
use async_trait::async_trait;
use parking_lot::Mutex;

use super::NatsSettings;
use super::pull::{PullFailure, pull_batch};
use super::resources::event_consumer_name;
use crate::api::lane::Lane;
use crate::ports::events::{EventConsumer, EventDelivery, EventStream, StartPolicy, StreamEvent};

const LANE_HEADER: &str = "Orbit-Lane";
const NEW_CONSUMER_INACTIVE_THRESHOLD: Duration = Duration::from_secs(60 * 60);

pub(super) struct NatsEventStream {
    jetstream: jetstream::Context,
    ack_wait: Duration,
    idle_poll: Duration,
    fetch_expires: Duration,
    consumers: Mutex<HashMap<String, PullConsumer>>,
}

impl NatsEventStream {
    pub(super) fn new(jetstream: jetstream::Context, settings: &NatsSettings) -> Self {
        Self {
            jetstream,
            ack_wait: settings.ack_wait.get(),
            idle_poll: settings.idle_poll.get(),
            fetch_expires: settings.fetch_expires.get(),
            consumers: Mutex::new(HashMap::new()),
        }
    }

    async fn find_or_open_consumer(
        &self,
        consumer: &EventConsumer,
    ) -> anyhow::Result<PullConsumer> {
        if let Some(existing) = self.consumers.lock().get(&consumer.name) {
            return Ok(existing.clone());
        }
        let stream = self.find_stream_of(&consumer.subjects).await?;
        let config = pull::Config {
            durable_name: Some(event_consumer_name(&consumer.name)),
            filter_subjects: consumer.subjects.clone(),
            deliver_policy: deliver_policy(consumer.start_from),
            ack_policy: AckPolicy::Explicit,
            ack_wait: self.ack_wait,
            max_ack_pending: i64::try_from(consumer.max_in_flight).unwrap_or(i64::MAX),
            inactive_threshold: inactive_threshold(consumer.start_from),
            ..Default::default()
        };
        let created = self
            .jetstream
            .create_consumer_on_stream(config, stream.as_str())
            .await?;
        let mut consumers = self.consumers.lock();
        Ok(consumers
            .entry(consumer.name.clone())
            .or_insert(created)
            .clone())
    }

    async fn find_stream_of(&self, subjects: &[String]) -> anyhow::Result<String> {
        let Some((first_subject, rest)) = subjects.split_first() else {
            bail!("an event consumer needs at least one subject");
        };
        let stream = self.find_stream_for_subject(first_subject).await?;
        for subject in rest {
            let other = self.find_stream_for_subject(subject).await?;
            if other != stream {
                bail!(
                    "the subjects {first_subject} and {subject} live in the streams {stream} and {other}, and one consumer reads one stream"
                );
            }
        }
        Ok(stream)
    }

    async fn find_stream_for_subject(&self, subject: &str) -> anyhow::Result<String> {
        self.jetstream
            .stream_by_subject(subject)
            .await
            .with_context(|| format!("no NATS stream holds the subject {subject}"))
    }
}

#[async_trait]
impl EventStream for NatsEventStream {
    async fn publish(&self, event: StreamEvent) -> anyhow::Result<()> {
        let mut headers = HeaderMap::new();
        if let Some(lane) = &event.lane {
            headers.insert(LANE_HEADER, lane.as_str());
        }
        self.jetstream
            .publish_with_headers(event.subject, headers, event.payload.into())
            .await?
            .await?;
        Ok(())
    }

    async fn pull(
        &self,
        consumer: &EventConsumer,
        max: usize,
    ) -> anyhow::Result<Vec<EventDelivery>> {
        let pull_consumer = self.find_or_open_consumer(consumer).await?;
        let pulled = pull_batch(
            &self.consumers,
            &consumer.name,
            pull_consumer,
            max,
            self.fetch_expires,
            decode_event,
            |failure| match failure {
                PullFailure::Undecodable(error) => log_undecodable_event(&consumer.name, error),
                PullFailure::TermFailed(error) => log_term_event_error(&consumer.name, error),
            },
        )
        .await?;
        Ok(pulled
            .into_iter()
            .map(|item| EventDelivery {
                event: item.value,
                delivery_count: item.delivery_count,
                in_flight: item.in_flight,
            })
            .collect())
    }

    async fn wait_for_ready(&self, _consumer: &EventConsumer) {
        tokio::time::sleep(self.idle_poll).await;
    }
}

fn decode_event(message: &Message) -> anyhow::Result<(StreamEvent, u64)> {
    let lane = message
        .headers
        .as_ref()
        .and_then(|headers| headers.get(LANE_HEADER))
        .map(|lane| {
            lane.as_str()
                .parse::<Lane>()
                .with_context(|| format!("invalid {LANE_HEADER} header"))
        })
        .transpose()?;
    let info = message.info().map_err(|error| anyhow!(error))?;
    let event = StreamEvent {
        subject: message.subject.to_string(),
        payload: message.payload.to_vec(),
        lane,
    };
    Ok((event, info.delivered.unsigned_abs()))
}

fn log_undecodable_event(consumer: &str, error: &anyhow::Error) {
    let error_message = format!("the event consumer {consumer} read an undecodable event: {error}");
    orbit_log_fields::warn!(
        safe(TRIGGER) = consumer,
        safe(ERROR_TYPE) = "undecodable_event",
        expanded(ERROR_MESSAGE) = error_message.as_str(),
        "the event stream dropped an undecodable event"
    );
}

fn log_term_event_error(consumer: &str, error: &str) {
    orbit_log_fields::warn!(
        safe(TRIGGER) = consumer,
        safe(ERROR_TYPE) = "term_failed",
        expanded(ERROR_MESSAGE) = error,
        "JetStream could not terminate an undecodable event"
    );
}

fn deliver_policy(start_from: StartPolicy) -> DeliverPolicy {
    match start_from {
        StartPolicy::Beginning => DeliverPolicy::All,
        StartPolicy::New => DeliverPolicy::New,
    }
}

fn inactive_threshold(start_from: StartPolicy) -> Duration {
    match start_from {
        StartPolicy::Beginning => Duration::ZERO,
        StartPolicy::New => NEW_CONSUMER_INACTIVE_THRESHOLD,
    }
}
