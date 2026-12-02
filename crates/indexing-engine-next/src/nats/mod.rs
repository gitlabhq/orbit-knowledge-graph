mod queue;
mod resources;
mod store;

use async_nats::jetstream;
use serde::Deserialize;
use std::sync::Arc;

use crate::clock::SystemClock;
use crate::config::NonZeroDuration;
use crate::lease::Lease;
use crate::ledger::Ledger;
use crate::ports::Ports;
use crate::stream::EventStream;
use crate::task::{TaskId, TaskMessage, TaskProgress, WorkerKey};
use crate::trigger::TimerKey;
use queue::NatsTaskQueue;
use resources::{OpenResources, open_resources};
use store::NatsVersionedStore;

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsSettings {
    pub replicas: usize,
    pub ack_wait: NonZeroDuration,
    pub idle_poll: NonZeroDuration,
    pub fetch_expires: NonZeroDuration,
    pub stream_check: NonZeroDuration,
}

pub struct NatsTransport {
    queue: Arc<NatsTaskQueue>,
    leases: Arc<NatsVersionedStore<WorkerKey, Lease>>,
    timers: Arc<NatsVersionedStore<TimerKey, u64>>,
    pending: Arc<NatsVersionedStore<WorkerKey, TaskMessage>>,
    progress: Arc<NatsVersionedStore<TaskId, TaskProgress>>,
}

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

impl NatsTransport {
    pub async fn open(client: async_nats::Client, settings: NatsSettings) -> anyhow::Result<Self> {
        let jetstream = jetstream::new(client);
        let OpenResources {
            stream,
            bucket,
            progress_bucket,
            opened,
        } = open_resources(&jetstream, &settings).await?;
        Ok(Self {
            queue: Arc::new(NatsTaskQueue::new(jetstream, stream, opened, &settings)),
            leases: Arc::new(NatsVersionedStore::new(bucket.clone(), "lease")),
            timers: Arc::new(NatsVersionedStore::new(bucket.clone(), "timer")),
            pending: Arc::new(NatsVersionedStore::new(bucket, "pending")),
            progress: Arc::new(NatsVersionedStore::new(progress_bucket, "progress")),
        })
    }

    pub fn ports(&self, ledger: Arc<dyn Ledger>, events: Arc<dyn EventStream>) -> Ports {
        Ports {
            clock: Arc::new(SystemClock),
            queue: self.queue.clone(),
            leases: self.leases.clone(),
            timers: self.timers.clone(),
            pending: self.pending.clone(),
            progress: self.progress.clone(),
            ledger,
            events,
        }
    }
}
