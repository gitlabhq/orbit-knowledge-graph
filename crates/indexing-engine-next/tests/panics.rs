mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;

use indexing_engine_next::backend::{Backend, Delivery, TaskMessage, TaskQueue};
use indexing_engine_next::event::{EngineEvent, LaneStep, Observer};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{Engine, EngineConfig, LaneConfig, LaneId};
use support::{MINUTE, SECOND, TaskPlanner, TestWorker, events, nonzero, tenant};
use tokio::sync::Notify;

struct PanickingWorker;

#[async_trait]
impl Worker for PanickingWorker {
    const NAME: &'static str = "panicking.worker";
    type Access = Exclusive;
    type Input = u64;
    type Output = ();

    fn key(input: &Self::Input) -> Key {
        Key::new("item", *input)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Self::Access>,
        input: Self::Input,
    ) -> Result<Outcome<Self::Output>, TaskError> {
        if input == 1 {
            panic!("boom on item 1");
        }
        Ok(Outcome::done(()))
    }
}

struct PanickingPlanner {
    panicked_once: AtomicBool,
}

#[async_trait]
impl Planner for PanickingPlanner {
    const NAME: &'static str = "panicking.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["items.changed"],
            batch: 10,
            linger: Duration::ZERO,
        }]
    }

    async fn plan(&self, ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        if !self.panicked_once.swap(true, Ordering::SeqCst) {
            panic!("planner exploded");
        }
        if let Fired::Events(batch) = fired {
            for item in batch.decode::<u64>()? {
                ctx.submit::<TestWorker>(tenant(), item);
            }
        }
        Ok(())
    }
}

struct PanickingReconciler {
    ticks: Arc<AtomicUsize>,
}

#[async_trait]
impl Reconciler for PanickingReconciler {
    const NAME: &'static str = "panicking.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, _ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        let tick = self.ticks.fetch_add(1, Ordering::SeqCst);
        if tick == 0 {
            panic!("reconciler exploded");
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_panicking_worker_dead_letters_and_does_not_stop_other_tasks() {
    let kit = Testkit::start(
        Engine::builder()
            .config(EngineConfig::default().with_lane(
                LaneId::new(PanickingWorker::NAME, Lane::DEFAULT),
                LaneConfig::new(nonzero(1), MINUTE),
            ))
            .module(|engine| {
                engine
                    .worker(PanickingWorker)
                    .planner(TaskPlanner::<PanickingWorker>::default());
            }),
    );

    kit.fire::<TaskPlanner<PanickingWorker>>(events([1, 2]))
        .await;
    tokio::time::timeout(5 * SECOND, kit.run_until_idle())
        .await
        .expect("the lane keeps serving after a worker panic");

    assert_eq!(
        kit.timeline(),
        [
            "0s panicking.worker/default item:1 submitted",
            "0s panicking.worker/default item:2 submitted",
            "0s panicking.worker/default item:1 started attempt 1",
            "0s panicking.worker/default item:1 worker panicked, dead-letter as panicked: boom on item 1",
            "0s panicking.worker/default item:2 started attempt 1",
            "0s panicking.worker/default item:2 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_panicking_planner_is_caught_and_retries_without_stopping_the_trigger_loop() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(PanickingPlanner {
                panicked_once: AtomicBool::new(false),
            });
    }));

    kit.publish_events("items.changed", &[7_u64]).await;
    tokio::time::timeout(10 * SECOND, kit.run_until_idle())
        .await
        .expect("the trigger loop recovers from a planner panic");

    assert_eq!(
        kit.timeline(),
        [
            "0s panicking.planner plan failed, retry in 1s: planner panicked: planner exploded",
            "1s test.worker/default task:7 submitted",
            "1s test.worker/default task:7 started attempt 1",
            "1s test.worker/default task:7 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_panicking_reconciler_is_caught_and_ticks_again_on_the_next_period() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.reconciler(PanickingReconciler {
            ticks: Arc::clone(&ticks),
        });
    }));

    tokio::time::sleep(MINUTE + SECOND).await;

    assert_eq!(ticks.load(Ordering::SeqCst), 2);
    assert_eq!(
        kit.timeline(),
        ["0s panicking.reconciler reconcile failed: reconciler exploded"]
    );
}

struct PanicOnceOnPullQueue {
    inner: Arc<dyn TaskQueue>,
    panicked: AtomicBool,
}

#[async_trait]
impl TaskQueue for PanicOnceOnPullQueue {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        self.inner.publish(message).await
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        if !self.panicked.swap(true, Ordering::SeqCst) {
            panic!("lane pull exploded");
        }
        self.inner.pull(lane, max).await
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        self.inner.wait_for_ready(lane).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        self.inner.wait_until_closed().await
    }
}

#[derive(Default)]
struct LanePanicObserver(AtomicUsize);

impl Observer for LanePanicObserver {
    fn observe(&self, event: &EngineEvent) {
        if let EngineEvent::Lane(lane) = event
            && matches!(lane.step, LaneStep::Panicked(_))
        {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_panicking_lane_loop_restarts_and_keeps_serving_tasks() {
    let memory = MemoryBackend::default();
    let base = memory.backend();
    let backend = Backend {
        queue: Arc::new(PanicOnceOnPullQueue {
            inner: base.queue,
            panicked: AtomicBool::new(false),
        }),
        ..base
    };
    let panics = Arc::new(LanePanicObserver::default());
    let config = EngineConfig::default().with_lane(
        LaneId::new(TestWorker::NAME, Lane::DEFAULT),
        LaneConfig::new(nonzero(1), MINUTE),
    );
    let engine = Engine::builder()
        .config(config)
        .ledger(memory.ledger())
        .observer(Arc::clone(&panics))
        .module(|module| {
            module.worker(TestWorker::default());
        })
        .build(backend)
        .expect("engine builds");

    engine
        .submit::<TestWorker>(tenant(), 1)
        .await
        .expect("submit task");
    let stop = Arc::new(Notify::new());
    let serve = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    for _ in 0..50 {
        if memory.is_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.notify_one();
    let _ = serve.await;

    assert_eq!(panics.0.load(Ordering::SeqCst), 1);
    assert!(
        memory.is_idle(),
        "lane loop must restart after panicking and complete queued tasks"
    );
}
