use std::collections::HashMap;
use std::hash::Hash;
use std::time::Duration;

use anyhow::anyhow;
use async_nats::jetstream::consumer::PullConsumer;
use async_nats::jetstream::{AckKind, Message};
use async_trait::async_trait;
use futures::StreamExt;
use futures::future::join_all;
use parking_lot::Mutex;

use crate::ports::queue::InFlight;

pub(super) struct NatsInFlight {
    message: Message,
}

impl NatsInFlight {
    pub(super) fn new(message: Message) -> Self {
        Self { message }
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

pub(super) struct Pulled<T> {
    pub(super) value: T,
    pub(super) delivery_count: u64,
    pub(super) in_flight: Box<dyn InFlight>,
}

pub(super) enum PullFailure<'a> {
    Undecodable(&'a anyhow::Error),
    TermFailed(&'a str),
}

pub(super) async fn pull_batch<K, T>(
    consumers: &Mutex<HashMap<K, PullConsumer>>,
    cache_key: &K,
    consumer: PullConsumer,
    max: usize,
    fetch_expires: Duration,
    decode: impl Fn(&Message) -> anyhow::Result<(T, u64)>,
    on_error: impl Fn(PullFailure<'_>),
) -> anyhow::Result<Vec<Pulled<T>>>
where
    K: Eq + Hash,
{
    if max == 0 {
        return Ok(Vec::new());
    }
    let batch = consumer
        .fetch()
        .max_messages(max)
        .expires(fetch_expires)
        .messages()
        .await;
    let mut batch = match batch {
        Ok(batch) => batch,
        Err(error) => {
            consumers.lock().remove(cache_key);
            return Err(anyhow!(error));
        }
    };

    let mut pulled = Vec::new();
    while let Some(message) = batch.next().await {
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                consumers.lock().remove(cache_key);
                release_pulled(&pulled).await;
                return Err(anyhow!(error));
            }
        };
        let (value, delivery_count) = match decode(&message) {
            Ok(decoded) => decoded,
            Err(error) => {
                on_error(PullFailure::Undecodable(&error));
                terminate_message(&message, &on_error).await;
                continue;
            }
        };
        pulled.push(Pulled {
            value,
            delivery_count,
            in_flight: Box::new(NatsInFlight::new(message)),
        });
    }
    Ok(pulled)
}

async fn release_pulled<T>(pulled: &[Pulled<T>]) {
    let nacks = pulled
        .iter()
        .map(|item| item.in_flight.nack(Duration::ZERO));
    let _ = join_all(nacks).await;
}

async fn terminate_message(message: &Message, on_error: &impl Fn(PullFailure<'_>)) {
    if let Err(error) = message.ack_with(AckKind::Term).await {
        let error_message = format!("{error}");
        on_error(PullFailure::TermFailed(&error_message));
    }
}
