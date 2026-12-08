mod support;

use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::time::Instant;

use indexing_engine_next::lease::HolderId;
use indexing_engine_next::ledger::LogLedger;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{BuildError, Engine, EngineConfig};
use support::{HOUR, MINUTE, ReplanReconciler, SECOND, TestPlanner, TestWorker};

struct CampaignReconciler;

struct EveryTenSecondsReconciler;

#[derive(Clone)]
struct TickReconciler {
    started: Instant,
    ticks: Arc<Mutex<Vec<Duration>>>,
    failures_left: Arc<Mutex<usize>>,
    runs_for: Duration,
}

#[async_trait]
impl Reconciler for CampaignReconciler {
    const NAME: &'static str = "campaign.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        ctx.campaign::<TestPlanner>("rebuild").await
    }
}

#[async_trait]
impl Reconciler for EveryTenSecondsReconciler {
    const NAME: &'static str = "every.ten.seconds.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(10);

    async fn reconcile(&self, _ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        Ok(())
    }
}

#[async_trait]
impl Reconciler for TickReconciler {
    const NAME: &'static str = "tick.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, _ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        self.ticks.lock().push(self.started.elapsed());
        tokio::time::sleep(self.runs_for).await;
        let mut failures_left = self.failures_left.lock();
        if *failures_left > 0 {
            *failures_left -= 1;
            return Err(anyhow!("the source of truth did not answer").into());
        }
        Ok(())
    }
}

impl TickReconciler {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            ticks: Arc::default(),
            failures_left: Arc::default(),
            runs_for: Duration::ZERO,
        }
    }

    fn failing_once() -> Self {
        Self {
            failures_left: Arc::new(Mutex::new(1)),
            ..Self::new()
        }
    }

    fn running_for(runs_for: Duration) -> Self {
        Self {
            runs_for,
            ..Self::new()
        }
    }

    fn list_ticks(&self) -> Vec<Duration> {
        self.ticks.lock().clone()
    }
}

fn tick_flow(reconciler: TickReconciler) -> Testkit {
    Testkit::start(Engine::builder().module(|engine| {
        engine.reconciler(reconciler);
    }))
}

fn build_pod(
    memory: &MemoryBackend,
    pod: &str,
    reconciler: TickReconciler,
    planner: bool,
) -> Engine {
    Engine::builder()
        .config(EngineConfig {
            planner,
            ..EngineConfig::default()
        })
        .ledger(memory.ledger())
        .holder(HolderId::new(pod))
        .module(|engine| {
            engine.reconciler(reconciler);
        })
        .build(memory.backend())
        .expect("the pod builds")
}

#[tokio::test(start_paused = true)]
async fn a_reconciler_runs_when_the_engine_starts_and_then_every_period() {
    let reconciler = TickReconciler::new();
    let _kit = tick_flow(reconciler.clone());

    tokio::time::sleep(2 * MINUTE + SECOND).await;

    assert_eq!(
        reconciler.list_ticks(),
        [Duration::ZERO, MINUTE, 2 * MINUTE]
    );
}

#[tokio::test(start_paused = true)]
async fn two_planner_pods_run_each_reconciler_tick_once() {
    let reconciler = TickReconciler::new();
    let memory = MemoryBackend::default();
    for pod in ["p1", "p2"] {
        let engine = build_pod(&memory, pod, reconciler.clone(), true);
        tokio::spawn(async move { engine.serve(std::future::pending()).await });
    }

    tokio::time::sleep(2 * MINUTE + SECOND).await;

    assert_eq!(
        reconciler.list_ticks(),
        [Duration::ZERO, MINUTE, 2 * MINUTE]
    );
}

#[tokio::test(start_paused = true)]
async fn a_pod_that_runs_no_triggers_runs_no_reconciler() {
    let reconciler = TickReconciler::new();
    let engine = build_pod(&MemoryBackend::default(), "p1", reconciler.clone(), false);
    tokio::spawn(async move { engine.serve(std::future::pending()).await });

    tokio::time::sleep(2 * MINUTE + SECOND).await;

    assert_eq!(reconciler.list_ticks(), Vec::<Duration>::new());
}

#[tokio::test(start_paused = true)]
async fn a_failed_reconcile_waits_for_the_next_tick() {
    let reconciler = TickReconciler::failing_once();
    let kit = tick_flow(reconciler.clone());

    tokio::time::sleep(MINUTE + SECOND).await;

    assert_eq!(reconciler.list_ticks(), [Duration::ZERO, MINUTE]);
    assert_eq!(
        kit.timeline(),
        ["0s tick.reconciler reconcile failed: the source of truth did not answer"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_reconcile_that_runs_past_its_limit_is_stopped() {
    let reconciler = TickReconciler::running_for(HOUR);
    let kit = tick_flow(reconciler.clone());

    tokio::time::sleep(MINUTE + SECOND).await;

    assert_eq!(reconciler.list_ticks(), [Duration::ZERO, MINUTE]);
    assert_eq!(
        kit.timeline(),
        ["30s tick.reconciler reconcile timed out after 30s"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_reconciler_asks_a_planner_to_replan_a_key_with_no_job() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_keys([1]))
            .reconciler(ReplanReconciler::for_keys([1]));
    }));

    kit.run_until_idle().await;
    tokio::time::sleep(MINUTE + SECOND).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_reconciler_asks_a_planner_to_start_a_campaign() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_keys([1, 2, 3]))
            .reconciler(CampaignReconciler);
    }));

    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;

    let submitted: Vec<String> = kit
        .timeline()
        .into_iter()
        .filter(|line| line.ends_with("submitted"))
        .collect();
    assert_eq!(
        submitted,
        [
            "0s test.worker/backfill task:1 submitted",
            "0s test.worker/backfill task:2 submitted",
            "0s test.worker/backfill task:3 submitted",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_reconciler_on_a_ledger_that_keeps_no_jobs_fails_its_tick() {
    let kit = Testkit::start(Engine::builder().ledger(LogLedger).module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_keys([1]))
            .reconciler(ReplanReconciler::for_keys([1]));
    }));

    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        ["0s replan.reconciler reconcile failed: the log ledger keeps no jobs"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_pod_that_restarts_in_a_period_another_pod_ran_waits_for_the_next_one() {
    let reconciler = TickReconciler::new();
    let memory = MemoryBackend::default();
    let first = build_pod(&memory, "p1", reconciler.clone(), true);
    let first = tokio::spawn(async move { first.serve(std::future::pending()).await });

    tokio::time::sleep(10 * SECOND).await;
    first.abort();
    let restarted = build_pod(&memory, "p1", reconciler.clone(), true);
    tokio::spawn(async move { restarted.serve(std::future::pending()).await });
    tokio::time::sleep(MINUTE - 10 * SECOND + SECOND).await;

    assert_eq!(reconciler.list_ticks(), [Duration::ZERO, MINUTE]);
}

#[tokio::test(start_paused = true)]
async fn a_pod_that_starts_too_late_in_a_period_to_finish_a_tick_waits_for_the_next_one() {
    let reconciler = TickReconciler::new();
    let memory = MemoryBackend::default();

    tokio::time::sleep(50 * SECOND).await;
    let engine = build_pod(&memory, "p1", reconciler.clone(), true);
    tokio::spawn(async move { engine.serve(std::future::pending()).await });
    tokio::time::sleep(10 * SECOND + SECOND).await;

    assert_eq!(reconciler.list_ticks(), [MINUTE]);
}

#[tokio::test(start_paused = true)]
async fn a_pod_that_starts_early_enough_in_a_period_to_finish_a_tick_runs_it() {
    let reconciler = TickReconciler::new();
    let memory = MemoryBackend::default();

    tokio::time::sleep(20 * SECOND).await;
    let engine = build_pod(&memory, "p1", reconciler.clone(), true);
    tokio::spawn(async move { engine.serve(std::future::pending()).await });
    tokio::time::sleep(40 * SECOND + SECOND).await;

    assert_eq!(reconciler.list_ticks(), [20 * SECOND, MINUTE]);
}

#[test]
fn a_reconciler_that_ticks_more_often_than_a_tick_may_last_does_not_build() {
    let built = Engine::builder()
        .module(|engine| {
            engine.reconciler(EveryTenSecondsReconciler);
        })
        .build(MemoryBackend::default().backend());

    assert_eq!(
        built.err(),
        Some(BuildError::ReconcilerTooFrequent {
            reconciler: "every.ten.seconds.reconciler",
            every: Duration::from_secs(10),
        })
    );
}
