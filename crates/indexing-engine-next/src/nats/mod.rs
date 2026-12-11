mod dead_letter;
mod events;
mod pull;
mod queue;
mod resources;
mod store;

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream;
use serde::Deserialize;

use crate::api::config::NonZeroDuration;
use crate::ports::Backend;
use crate::ports::clock::SystemClock;
use crate::protocol::lease::LeaseRules;
use dead_letter::NatsDeadLetterQueue;
use events::NatsEventStream;
use queue::NatsTaskQueue;
use resources::{OpenResources, open_resources};
use store::NatsKeyValueStore;

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsSettings {
    pub replicas: usize,
    pub ack_wait: NonZeroDuration,
    pub idle_poll: NonZeroDuration,
    pub fetch_expires: NonZeroDuration,
    pub stream_check: NonZeroDuration,
}

const SKEW_MARGIN: Duration = Duration::from_secs(5);

impl Default for NatsSettings {
    fn default() -> Self {
        Self {
            replicas: 1,
            ack_wait: NonZeroDuration::from_secs(60),
            idle_poll: NonZeroDuration::from_secs(1),
            fetch_expires: NonZeroDuration::from_secs(1),
            stream_check: NonZeroDuration::from_secs(5),
        }
    }
}

pub async fn open_backend(
    client: async_nats::Client,
    settings: NatsSettings,
) -> anyhow::Result<Backend> {
    let jetstream = jetstream::new(client);
    let OpenResources {
        stream,
        bucket,
        progress_bucket,
        opened,
    } = open_resources(&jetstream, &settings).await?;
    Ok(Backend {
        clock: Arc::new(SystemClock),
        queue: Arc::new(NatsTaskQueue::new(
            jetstream.clone(),
            stream,
            opened,
            &settings,
        )),
        dead_letters: Arc::new(NatsDeadLetterQueue::new(jetstream.clone())),
        state: Arc::new(NatsKeyValueStore::new(bucket)),
        expiring: Arc::new(NatsKeyValueStore::new(progress_bucket)),
        events: Arc::new(NatsEventStream::new(jetstream, &settings)),
        lease_rules: renew_before_ack_wait(&settings),
    })
}

fn renew_before_ack_wait(settings: &NatsSettings) -> LeaseRules {
    let ack_wait = settings.ack_wait.get();
    LeaseRules {
        ttl: ack_wait,
        renew_every: ack_wait / 3,
        skew_margin: SKEW_MARGIN,
    }
}
