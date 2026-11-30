use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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

struct QuietQueue {
    pulls: Arc<AtomicUsize>,
    pull_fails: bool,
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

#[async_trait]
impl TaskQueue for QuietQueue {
    async fn publish(&self, _message: TaskMessage) -> anyhow::Result<()> {
        Ok(())
    }

    async fn pull(&self, _lane: &LaneId, _max: usize) -> anyhow::Result<Vec<Delivery>> {
        self.pulls.fetch_add(1, Ordering::SeqCst);
        if self.pull_fails {
            return Err(anyhow!("NATS doesn't answer"));
        }
        Ok(Vec::new())
    }

    async fn wait_for_ready(&self, _lane: &LaneId) {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        std::future::pending().await
    }
}

fn build_noop_engine() -> Engine {
    let lane = LaneId::new(NoopWorker::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
    Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(NoopWorker);
        })
        .build()
        .expect("the engine builds")
}

async fn count_pulls_in_one_minute(pull_fails: bool) -> usize {
    let pulls = Arc::new(AtomicUsize::new(0));
    let ports = Ports {
        queue: Arc::new(QuietQueue {
            pulls: Arc::clone(&pulls),
            pull_fails,
        }),
        ..SimulatedNats::default().ports()
    };
    let engine = build_noop_engine();

    let served = tokio::time::timeout(
        Duration::from_secs(60),
        engine.serve(ports, HolderId::new("p1"), RULES),
    )
    .await;

    assert!(
        served.is_err(),
        "serve keeps running while the queue is open"
    );
    pulls.load(Ordering::SeqCst)
}

#[tokio::test(start_paused = true)]
async fn an_idle_lane_pulls_at_most_once_per_second() {
    let pulls = count_pulls_in_one_minute(false).await;

    assert!((1..=61).contains(&pulls), "{pulls} pulls in one minute");
}

#[tokio::test(start_paused = true)]
async fn a_lane_waits_after_a_failed_pull_before_it_pulls_again() {
    let pulls = count_pulls_in_one_minute(true).await;

    assert!((1..=61).contains(&pulls), "{pulls} pulls in one minute");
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
    let engine = build_noop_engine();

    let served = engine.serve(closed, HolderId::new("p1"), RULES).await;

    let error = served.expect_err("serve stops when the queue closes");
    assert_eq!(error.to_string(), "the task stream is gone");
}
