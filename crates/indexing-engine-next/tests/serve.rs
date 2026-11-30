use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::lease::{HolderId, LeaseRules};
use indexing_engine_next::ports::Ports;
use indexing_engine_next::prelude::*;
use indexing_engine_next::task::{Delivery, TaskMessage, TaskQueue};
use indexing_engine_next::testkit::simulation::SimulatedNats;
use indexing_engine_next::{Engine, EngineConfig, LaneConfig, LaneId};

const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(20),
};

struct NoopWorker;

struct ClosedQueue {
    inner: Arc<dyn TaskQueue>,
}

#[async_trait]
impl Worker for NoopWorker {
    const NAME: &'static str = "serve.noop";
    const EXCLUSIVE: bool = false;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        Key::new("serve", input)
    }

    async fn run(&self, _ctx: &TaskContext, _input: u64) -> Result<Outcome<()>, TaskError> {
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl TaskQueue for ClosedQueue {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        self.inner.publish(message).await
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        self.inner.pull(lane, max).await
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        self.inner.wait_for_ready(lane).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        anyhow!("the task stream is gone")
    }
}

#[tokio::test(start_paused = true)]
async fn a_submit_fails_for_a_worker_that_no_module_registered() {
    let nats = SimulatedNats::default();
    let engine = Engine::builder().build().expect("an empty engine builds");

    let submitted = engine
        .submit::<NoopWorker>(&nats.ports(), Tenant::new("serve"), &1, Lane::DEFAULT)
        .await;

    let error = submitted.expect_err("the submit names an unregistered worker");
    assert!(error.to_string().contains("serve.noop"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn serve_returns_the_error_once_the_task_queue_closes() {
    let nats = SimulatedNats::default();
    let ports = nats.ports();
    let closed = Ports {
        queue: Arc::new(ClosedQueue {
            inner: Arc::clone(&ports.queue),
        }),
        ..ports
    };
    let lane = LaneId::new(NoopWorker::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(1).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
    let engine = Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(NoopWorker);
        })
        .build()
        .expect("the engine builds");

    let served = engine.serve(closed, HolderId::new("p1"), RULES).await;

    let error = served.expect_err("serve stops when the queue closes");
    assert_eq!(error.to_string(), "the task stream is gone");
}
