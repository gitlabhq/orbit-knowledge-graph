use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::backend::Backend;
use indexing_engine_next::backend::{Delivery, TaskMessage, TaskQueue, WorkerKey};
use indexing_engine_next::lease::Lease;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{Engine, EngineConfig, LaneConfig, LaneId, Module};
use tokio::sync::Notify;

struct NoopWorker;

struct SlowExclusiveWorker {
    started: Arc<Notify>,
    finish: Arc<Notify>,
    runs: Arc<AtomicUsize>,
}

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
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        Key::new("serve", input)
    }

    async fn run(&self, _ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Worker for SlowExclusiveWorker {
    const NAME: &'static str = "serve.slow";
    type Access = Exclusive;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        Key::new("serve", input)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Exclusive>,
        _input: u64,
    ) -> Result<Outcome<()>, TaskError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        self.finish.notified().await;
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

fn register_noop(module: &mut Module) {
    module.worker(NoopWorker);
}

fn build_noop_engine(memory: &MemoryBackend, backend: Backend) -> Engine {
    let lane = LaneId::new(NoopWorker::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
    Engine::builder()
        .config(config)
        .ledger(memory.ledger())
        .module(register_noop)
        .build(backend)
        .expect("the engine builds")
}

async fn count_pulls_in_one_minute(pull_fails: bool) -> usize {
    let pulls = Arc::new(AtomicUsize::new(0));
    let memory = MemoryBackend::default();
    let backend = Backend {
        queue: Arc::new(QuietQueue {
            pulls: Arc::clone(&pulls),
            pull_fails,
        }),
        ..memory.backend()
    };
    let engine = build_noop_engine(&memory, backend);

    let served = tokio::time::timeout(
        Duration::from_secs(60),
        engine.serve(std::future::pending()),
    )
    .await;

    assert!(
        served.is_err(),
        "serve keeps running while the queue is open"
    );
    pulls.load(Ordering::SeqCst)
}

#[tokio::test(start_paused = true)]
async fn a_host_builds_the_engine_on_a_backend_then_submits_and_serves() {
    let memory = MemoryBackend::default();
    let engine = build_noop_engine(&memory, memory.backend());

    let task = engine
        .submit::<NoopWorker>(Tenant::new("serve"), 7)
        .lane(Lane::DEFAULT)
        .await
        .expect("the submit reaches the backend");
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let engine = engine.clone();
        let shutdown = Arc::clone(&shutdown);
        async move { engine.serve(shutdown.notified()).await }
    });
    let ledger = memory.ledger();
    let done = tokio::time::timeout(Duration::from_secs(60), async {
        while !ledger
            .read_last_job(
                &Tenant::new("serve"),
                NoopWorker::NAME,
                &Key::new("serve", 7),
            )
            .is_some_and(|job| job.is_done())
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    shutdown.notify_one();
    let served = serving.await.expect("serve joins cleanly");

    assert!(done.is_ok(), "the task {task:?} ends done");
    assert!(served.is_ok(), "{served:?}");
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
    let memory = MemoryBackend::default();
    let engine = Engine::builder()
        .build(memory.backend())
        .expect("an empty engine builds");

    let submitted = engine.submit::<NoopWorker>(Tenant::new("serve"), 1).await;

    let error = submitted.expect_err("the submit names an unregistered worker");
    assert!(error.to_string().contains("serve.noop"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn serve_returns_the_error_once_the_task_queue_closes() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let closed = Backend {
        queue: Arc::new(ClosedQueue {
            inner: Arc::clone(&backend.queue),
        }),
        ..backend
    };
    let engine = build_noop_engine(&memory, closed);

    let served = engine.serve(std::future::pending()).await;

    let error = served.expect_err("serve stops when the queue closes");
    assert_eq!(error.to_string(), "the task stream is gone");
}

#[tokio::test(start_paused = true)]
async fn serve_drains_in_flight_tasks_and_releases_leases_on_shutdown() {
    let memory = MemoryBackend::default();
    let started = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let runs = Arc::new(AtomicUsize::new(0));
    let worker = SlowExclusiveWorker {
        started: Arc::clone(&started),
        finish: Arc::clone(&finish),
        runs: Arc::clone(&runs),
    };
    let lane = LaneId::new(SlowExclusiveWorker::NAME, Lane::DEFAULT);
    let config = EngineConfig::default().with_lane(
        lane,
        LaneConfig::new(NonZeroU32::MIN, Duration::from_secs(60)),
    );
    let engine = Engine::builder()
        .config(config)
        .ledger(memory.ledger())
        .module(|module| {
            module.worker(worker);
        })
        .build(memory.backend())
        .expect("the engine builds");

    engine
        .submit::<SlowExclusiveWorker>(Tenant::new("serve"), 1)
        .await
        .expect("first task submits");
    engine
        .submit::<SlowExclusiveWorker>(Tenant::new("serve"), 2)
        .await
        .expect("second task submits");

    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let engine = engine.clone();
        let shutdown = Arc::clone(&shutdown);
        async move { engine.serve(shutdown.notified()).await }
    });

    started.notified().await;
    shutdown.notify_one();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !serving.is_finished(),
        "serve waits for the in-flight task to finish"
    );

    finish.notify_one();
    let served = serving.await.expect("serve joins cleanly");
    assert!(served.is_ok(), "{served:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    let first_job = memory
        .ledger()
        .read_last_job(
            &Tenant::new("serve"),
            SlowExclusiveWorker::NAME,
            &Key::new("serve", 1),
        )
        .expect("first job is recorded");
    assert!(first_job.is_done(), "{first_job:?}");

    let lease_key = WorkerKey {
        worker: SlowExclusiveWorker::NAME.to_owned(),
        key: Key::new("serve", 1),
    };
    let stored = memory
        .backend()
        .leases
        .read(&lease_key)
        .await
        .expect("the lease store reads the key");
    assert!(
        matches!(stored.value, Some(Lease::Released { .. })),
        "the drained task releases its lease: {stored:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_empty_engine_stays_serving_until_shutdown_fires() {
    let memory = MemoryBackend::default();
    let engine = Engine::builder()
        .build(memory.backend())
        .expect("an empty engine builds");
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let shutdown = Arc::clone(&shutdown);
        async move { engine.serve(shutdown.notified()).await }
    });

    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!serving.is_finished(), "an empty engine stays open");

    shutdown.notify_one();
    let served = serving.await.expect("serve joins cleanly");
    assert!(served.is_ok(), "{served:?}");
}
