mod support;

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Notify;

use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{Engine, EngineConfig, LaneConfig, LaneId};
use support::{MINUTE, SECOND, nonzero};

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl LogBuffer {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

struct LoggingWorker;

#[async_trait]
impl Worker for LoggingWorker {
    const NAME: &'static str = "logging.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &Self::Input) -> Key {
        Key::new("item", *input)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Self::Access>,
        _input: Self::Input,
    ) -> Result<Outcome<Self::Output>, TaskError> {
        orbit_log_fields::info!("worker ran inside its span");
        Ok(Outcome::done(()))
    }
}

struct LoggingPlanner;

#[async_trait]
impl Planner for LoggingPlanner {
    const NAME: &'static str = "logging.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Timer("sync")]
    }

    async fn plan(&self, ctx: &mut PlanContext, _fired: Fired) -> Result<(), PlanError> {
        orbit_log_fields::info!("planner ran inside its span");
        ctx.submit::<LoggingWorker>(Tenant::new("tenant-1"), 7);
        Ok(())
    }
}

struct LoggingReconciler;

#[async_trait]
impl Reconciler for LoggingReconciler {
    const NAME: &'static str = "logging.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, _ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        orbit_log_fields::info!("reconciler ran inside its span");
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn engine_runs_worker_planner_and_reconciler_inside_tracing_spans_and_logs_lifecycle() {
    let buffer = LogBuffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let memory = MemoryBackend::default();
    let config = EngineConfig {
        planner: true,
        ..EngineConfig::default()
    }
    .with_lane(
        LaneId::new("logging.worker", Lane::DEFAULT),
        LaneConfig::new(nonzero(1), MINUTE),
    )
    .with_timer(
        "sync",
        indexing_engine_next::TimerConfig {
            every: indexing_engine_next::NonZeroDuration::from_secs(60),
        },
    );
    let engine = Engine::builder()
        .config(config)
        .ledger(memory.ledger())
        .module(|module| {
            module
                .worker(LoggingWorker)
                .planner(LoggingPlanner)
                .reconciler(LoggingReconciler);
        })
        .build(memory.backend())
        .expect("the engine builds");

    let stop = Arc::new(Notify::new());
    let wait_stop = Arc::clone(&stop);
    let serving = tokio::spawn(async move {
        engine
            .serve(async move {
                wait_stop.notified().await;
            })
            .await
    });

    tokio::time::sleep(MINUTE + SECOND).await;
    stop.notify_one();
    serving.await.unwrap().expect("the engine stops cleanly");

    let logs = buffer.text();
    let lines: Vec<&str> = logs.lines().collect();
    let worker_line = lines
        .iter()
        .find(|line| line.contains("worker ran inside its span"))
        .unwrap_or_else(|| panic!("worker log missing from:\n{logs}"));
    for expected in [
        "engine.task",
        "task=\"logging.worker\"",
        "lane=\"default\"",
        "job_id=",
        "task_id=",
        "attempt=1",
    ] {
        assert!(
            worker_line.contains(expected),
            "{expected} missing from worker line: {worker_line}"
        );
    }

    let planner_line = lines
        .iter()
        .find(|line| line.contains("planner ran inside its span"))
        .unwrap_or_else(|| panic!("planner log missing from:\n{logs}"));
    for expected in [
        "engine.plan",
        "task=\"logging.planner\"",
        "trigger=\"timer\"",
    ] {
        assert!(
            planner_line.contains(expected),
            "{expected} missing from planner line: {planner_line}"
        );
    }

    let reconciler_line = lines
        .iter()
        .find(|line| line.contains("reconciler ran inside its span"))
        .unwrap_or_else(|| panic!("reconciler log missing from:\n{logs}"));
    for expected in ["engine.reconcile", "task=\"logging.reconciler\""] {
        assert!(
            reconciler_line.contains(expected),
            "{expected} missing from reconciler line: {reconciler_line}"
        );
    }

    for expected in [
        "the engine started",
        "a lane loop started",
        "the engine is stopping",
        "the engine stopped",
    ] {
        assert!(logs.contains(expected), "{expected} missing from:\n{logs}");
    }
}

#[tokio::test]
async fn uncontended_pool_acquire_on_system_clock_does_not_log_pool_wait() {
    let buffer = LogBuffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let memory = MemoryBackend::default();
    let mut backend = memory.backend();
    backend.clock = Arc::new(indexing_engine_next::backend::SystemClock);
    let config = EngineConfig::default()
        .with_lane(
            LaneId::new("pool.worker", Lane::DEFAULT),
            LaneConfig::new(nonzero(1), MINUTE),
        )
        .with_pool("parse", indexing_engine_next::PoolConfig::Local(nonzero(1)));
    let done = Arc::new(Notify::new());
    let signal = Arc::clone(&done);
    let engine = Engine::builder()
        .config(config)
        .ledger(memory.ledger())
        .module(|module| {
            module
                .pool("parse")
                .worker(UncontendedPoolWorker { done: signal });
        })
        .build(backend)
        .expect("the engine builds");

    let stop = Arc::new(Notify::new());
    let wait_stop = Arc::clone(&stop);
    let serving_engine = engine.clone();
    let serving = tokio::spawn(async move {
        serving_engine
            .serve(async move {
                wait_stop.notified().await;
            })
            .await
    });

    engine
        .submit::<UncontendedPoolWorker>(Tenant::new("tenant-1"), 1)
        .await
        .expect("the task submits");
    tokio::time::timeout(MINUTE, done.notified())
        .await
        .expect("the worker acquires the pool and finishes");
    stop.notify_one();
    serving.await.unwrap().expect("the engine stops cleanly");

    let logs = buffer.text();
    assert!(
        !logs.contains("a task waited for a pool permit"),
        "unexpected pool wait log on uncontended acquire:\n{logs}"
    );
}

struct UncontendedPoolWorker {
    done: Arc<Notify>,
}

#[async_trait]
impl Worker for UncontendedPoolWorker {
    const NAME: &'static str = "pool.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &Self::Input) -> Key {
        Key::new("item", *input)
    }

    async fn run(
        &self,
        ctx: &TaskContext<Self::Access>,
        _input: Self::Input,
    ) -> Result<Outcome<Self::Output>, TaskError> {
        let _permit = ctx.pool("parse").await?;
        self.done.notify_one();
        Ok(Outcome::done(()))
    }
}
