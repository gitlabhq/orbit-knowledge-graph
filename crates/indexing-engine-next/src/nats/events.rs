use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use async_nats::HeaderMap;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull};
use async_nats::jetstream::{self, AckKind, Message};
use async_trait::async_trait;
use futures::StreamExt;
use futures::future::try_join_all;
use tokio::time::Instant;

use super::NatsSettings;
use super::resources::EVENT_STREAM;
use crate::lane::Lane;
use crate::stream::{EventConsumer, EventDelivery, EventStream, StreamEvent};
use crate::task::InFlight;

const LANE_HEADER: &str = "Orbit-Lane";
const SHORTEST_FETCH: Duration = Duration::from_millis(10);

pub(super) struct NatsEventStream {
    jetstream: jetstream::Context,
    ack_wait: Duration,
    fetch_expires: Duration,
    readers: parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<Reader>>>>,
}

struct Reader {
    consumer: PullConsumer,
    fetched: Vec<Message>,
    first_seen: Option<Instant>,
}

struct NatsBatchInFlight {
    messages: Vec<Message>,
}

impl NatsEventStream {
    pub(super) fn new(jetstream: jetstream::Context, settings: &NatsSettings) -> Self {
        Self {
            jetstream,
            ack_wait: settings.ack_wait.get(),
            fetch_expires: settings.fetch_expires.get(),
            readers: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    async fn find_or_open_reader(
        &self,
        consumer: &EventConsumer,
    ) -> anyhow::Result<Arc<tokio::sync::Mutex<Reader>>> {
        if let Some(reader) = self.readers.lock().get(&consumer.name) {
            return Ok(Arc::clone(reader));
        }
        let stream = self.find_stream_of(&consumer.subjects).await?;
        let config = pull::Config {
            durable_name: Some(durable_name(&consumer.name)),
            filter_subjects: consumer.subjects.clone(),
            deliver_policy: choose_deliver_policy(&stream),
            ack_policy: AckPolicy::Explicit,
            ack_wait: self.ack_wait,
            max_ack_pending: i64::try_from(consumer.batch).unwrap_or(i64::MAX),
            ..Default::default()
        };
        let created = self
            .jetstream
            .create_consumer_on_stream(config, stream.as_str())
            .await?;
        let reader = Arc::new(tokio::sync::Mutex::new(Reader {
            consumer: created,
            fetched: Vec::new(),
            first_seen: None,
        }));
        let mut readers = self.readers.lock();
        Ok(Arc::clone(
            readers.entry(consumer.name.clone()).or_insert(reader),
        ))
    }

    async fn find_stream_of(&self, subjects: &[String]) -> anyhow::Result<String> {
        let mut found: Option<(String, &String)> = None;
        for subject in subjects {
            let stream = self
                .jetstream
                .stream_by_subject(subject.as_str())
                .await
                .with_context(|| format!("no NATS stream holds the subject {subject}"))?;
            match &found {
                Some((first, first_subject)) if *first != stream => bail!(
                    "the subjects {first_subject} and {subject} live in the streams {first} and {stream}, and one consumer reads one stream"
                ),
                Some(_) => {}
                None => found = Some((stream, subject)),
            }
        }
        found
            .map(|(stream, _)| stream)
            .ok_or_else(|| anyhow!("an event consumer needs at least one subject"))
    }

    async fn fetch_into(
        &self,
        reader: &mut Reader,
        max: usize,
        expires: Duration,
    ) -> anyhow::Result<()> {
        let mut batch = reader
            .consumer
            .fetch()
            .max_messages(max)
            .expires(expires.max(SHORTEST_FETCH))
            .messages()
            .await
            .map_err(|error| anyhow!(error))?;
        while let Some(message) = batch.next().await {
            reader
                .fetched
                .push(message.map_err(|error| anyhow!(error))?);
        }
        Ok(())
    }
}

#[async_trait]
impl EventStream for NatsEventStream {
    async fn publish(&self, event: StreamEvent) -> anyhow::Result<()> {
        let mut headers = HeaderMap::new();
        if let Some(lane) = &event.lane {
            headers.insert(LANE_HEADER, lane.to_string().as_str());
        }
        self.jetstream
            .publish_with_headers(event.subject, headers, event.payload.into())
            .await?
            .await?;
        Ok(())
    }

    async fn pull(&self, consumer: &EventConsumer) -> anyhow::Result<EventDelivery> {
        let reader = self.find_or_open_reader(consumer).await?;
        let mut reader = reader.lock().await;
        while reader.fetched.is_empty() {
            self.fetch_into(&mut reader, consumer.batch, self.fetch_expires)
                .await?;
        }
        let first_seen = *reader.first_seen.get_or_insert_with(Instant::now);
        let linger_ends = first_seen + consumer.linger;
        while reader.fetched.len() < consumer.batch && Instant::now() < linger_ends {
            let missing = consumer.batch - reader.fetched.len();
            let expires = linger_ends.saturating_duration_since(Instant::now());
            self.fetch_into(&mut reader, missing, expires).await?;
        }

        reader.first_seen = None;
        let messages = std::mem::take(&mut reader.fetched);
        let events = messages
            .iter()
            .map(read_event)
            .collect::<anyhow::Result<_>>()?;
        let delivery_count = messages
            .iter()
            .filter_map(|message| message.info().ok())
            .map(|info| info.delivered.unsigned_abs())
            .max()
            .unwrap_or(1);
        Ok(EventDelivery {
            events,
            delivery_count,
            in_flight: Box::new(NatsBatchInFlight { messages }),
        })
    }
}

#[async_trait]
impl InFlight for NatsBatchInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        let acks = self.messages.iter().map(|message| message.double_ack());
        try_join_all(acks).await.map_err(|error| anyhow!(error))?;
        Ok(())
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        let acks = self
            .messages
            .iter()
            .map(|message| message.ack_with(AckKind::Progress));
        try_join_all(acks).await.map_err(|error| anyhow!(error))?;
        Ok(())
    }

    async fn nack(&self, delay: Duration) -> anyhow::Result<()> {
        let nacks = self
            .messages
            .iter()
            .map(|message| message.ack_with(AckKind::Nak(Some(delay))));
        try_join_all(nacks).await.map_err(|error| anyhow!(error))?;
        Ok(())
    }
}

fn read_event(message: &Message) -> anyhow::Result<StreamEvent> {
    let lane = message
        .headers
        .as_ref()
        .and_then(|headers| headers.get(LANE_HEADER))
        .map(|lane| {
            Lane::parse(lane.as_str())
                .ok_or_else(|| anyhow!("the {LANE_HEADER} header holds no valid lane: {lane}"))
        })
        .transpose()?;
    Ok(StreamEvent {
        subject: message.subject.to_string(),
        payload: message.payload.to_vec(),
        lane,
    })
}

fn choose_deliver_policy(stream: &str) -> DeliverPolicy {
    if stream == EVENT_STREAM {
        return DeliverPolicy::All;
    }
    DeliverPolicy::New
}

fn durable_name(consumer: &str) -> String {
    format!("engine-events-{}", consumer.replace(['.', '*', '>'], "-"))
}
