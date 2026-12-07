use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use async_nats::HeaderMap;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull};
use async_nats::jetstream::{self, AckKind, Message};
use async_trait::async_trait;
use futures::StreamExt;
use futures::future::join_all;
use parking_lot::Mutex;

use super::NatsSettings;
use super::queue::NatsInFlight;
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
        if max == 0 {
            return Ok(Vec::new());
        }
        let pull_consumer = self.find_or_open_consumer(consumer).await?;
        let batch = pull_consumer
            .fetch()
            .max_messages(max)
            .expires(self.fetch_expires)
            .messages()
            .await;
        let mut batch = match batch {
            Ok(batch) => batch,
            Err(error) => {
                self.consumers.lock().remove(&consumer.name);
                return Err(anyhow!(error));
            }
        };

        let mut deliveries = Vec::new();
        while let Some(message) = batch.next().await {
            let message = match message {
                Ok(message) => message,
                Err(error) => {
                    self.consumers.lock().remove(&consumer.name);
                    release_pulled(&deliveries).await;
                    return Err(anyhow!(error));
                }
            };
            let (event, delivery_count) = match decode_event(&message) {
                Ok(decoded) => decoded,
                Err(error) => {
                    drop_undecodable_event(&consumer.name, &message, &error).await;
                    continue;
                }
            };
            deliveries.push(EventDelivery {
                event,
                delivery_count,
                in_flight: Box::new(NatsInFlight::new(message)),
            });
        }
        Ok(deliveries)
    }

    async fn wait_for_ready(&self, _consumer: &EventConsumer) {
        tokio::time::sleep(self.idle_poll).await;
    }
}

async fn release_pulled(deliveries: &[EventDelivery]) {
    let nacks = deliveries
        .iter()
        .map(|delivery| delivery.in_flight.nack(Duration::ZERO));
    let _ = join_all(nacks).await;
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

async fn drop_undecodable_event(consumer: &str, message: &Message, error: &anyhow::Error) {
    let error_message = format!("the event consumer {consumer} read an undecodable event: {error}");
    orbit_log_fields::warn!(
        safe(TRIGGER) = consumer,
        safe(ERROR_TYPE) = "undecodable_event",
        expanded(ERROR_MESSAGE) = error_message.as_str(),
        "the event stream dropped an undecodable event"
    );
    if let Err(error) = message.ack_with(AckKind::Term).await {
        let error_message = format!("{error}");
        orbit_log_fields::warn!(
            safe(TRIGGER) = consumer,
            safe(ERROR_TYPE) = "term_failed",
            expanded(ERROR_MESSAGE) = error_message.as_str(),
            "the event stream could not end an undecodable event"
        );
    }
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
