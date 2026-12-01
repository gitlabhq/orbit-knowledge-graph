mod queue;
mod resources;
mod store;

use async_nats::jetstream;
use serde::Deserialize;
use std::sync::Arc;

use crate::clock::SystemClock;
use crate::config::MAX_TASK_AGE;
use crate::config::NonZeroDuration;
use crate::lease::Lease;
use crate::ledger::Ledger;
use crate::ports::Ports;
use crate::task::{TaskId, TaskMessage, TaskProgress, WorkerKey};
use crate::trigger::DoneEvents;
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
            opened,
        } = open_resources(&jetstream, &settings).await?;
        let leases = NatsVersionedStore::new(jetstream.clone(), bucket.clone(), "lease");
        let pending = NatsVersionedStore::new(jetstream.clone(), bucket.clone(), "pending");
        let progress = NatsVersionedStore::new(jetstream.clone(), bucket, "progress")
            .expiring_after(MAX_TASK_AGE);
        Ok(Self {
            queue: Arc::new(NatsTaskQueue::new(jetstream, stream, opened, &settings)),
            leases: Arc::new(leases),
            pending: Arc::new(pending),
            progress: Arc::new(progress),
        })
    }

    pub fn ports(&self, ledger: Arc<dyn Ledger>, done: Arc<dyn DoneEvents>) -> Ports {
        Ports {
            clock: Arc::new(SystemClock),
            queue: self.queue.clone(),
            leases: self.leases.clone(),
            pending: self.pending.clone(),
            progress: self.progress.clone(),
            ledger,
            done,
        }
    }
}
