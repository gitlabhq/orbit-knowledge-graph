use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use orbit_observability::indexer::engine_next as metric;

use indexing_engine_next::backend::{
    EventConsumer, EventDelivery, EventStream, InFlight, StreamEvent,
};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{Engine, EngineConfig, LaneConfig, LaneId, PoolConfig};

use crate::support::{
    MINUTE, MetricHarness, ReplanReconciler, Run, RunningEngine, SECOND, TestPlanner, TestWorker,
    events, manual, nonzero, wait_until,
};

struct FailingEventStream;

#[async_trait]
impl EventStream for FailingEventStream {
    async fn publish(&self, _event: StreamEvent) -> anyhow::Result<()> {
        Ok(())
    }

    async fn pull(
        &self,
        _consumer: &EventConsumer,
        _max: usize,
    ) -> anyhow::Result<Vec<EventDelivery>> {
        Err(anyhow!("stream disconnected"))
    }

    async fn wait_for_ready(&self, _consumer: &EventConsumer) {
        std::future::pending().await
    }
}

struct FailingStreamPlanner;

#[async_trait]
impl Planner for FailingStreamPlanner {
    const NAME: &'static str = "failing.stream.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["items.changed"],
            batch: 10,
            linger: Duration::ZERO,
        }]
    }

    async fn plan(&self, _ctx: &mut PlanContext, _fired: Fired) -> Result<(), PlanError> {
        Err(anyhow!("the stream payload could not be planned").into())
    }
}

#[tokio::test(start_paused = true)]
async fn task_metrics_record_submits_outcomes_rows_durations_and_failures() {
    let metrics = MetricHarness::new();
    let worker = TestWorker::default()
        .runs(1, [Run::DoneWithRows("nodes", 42)])
        .runs(2, [Run::NoChange])
        .runs(3, [Run::Error(TaskError::permanent(anyhow!("bad input")))]);
    let kit = Testkit::start(Engine::builder().meter(&metrics.meter).module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([1, 1, 2, 3])).await;
    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;
    metrics.flush();

    let default = &[("worker", "test.worker"), ("lane", "default")];
    assert_eq!(
        metrics.counter(
            metric::TASKS_SUBMITTED.otel_name,
            &[
                ("worker", "test.worker"),
                ("lane", "default"),
                ("outcome", "added")
            ]
        ),
        3
    );
    assert_eq!(
        metrics.counter(
            metric::TASKS_SUBMITTED.otel_name,
            &[
                ("worker", "test.worker"),
                ("lane", "default"),
                ("outcome", "already_pending")
            ]
        ),
        1
    );
    assert_eq!(
        metrics.counter(
            metric::TASKS_FINISHED.otel_name,
            &[
                ("worker", "test.worker"),
                ("lane", "default"),
                ("outcome", "done")
            ]
        ),
        1
    );
    assert_eq!(
        metrics.counter(
            metric::TASKS_FINISHED.otel_name,
            &[
                ("worker", "test.worker"),
                ("lane", "default"),
                ("outcome", "no_change")
            ]
        ),
        1
    );
    assert_eq!(metrics.counter(metric::TASK_ROWS.otel_name, default), 42);
    assert_eq!(
        metrics.counter(
            metric::TASK_FAILURES.otel_name,
            &[
                ("worker", "test.worker"),
                ("lane", "default"),
                ("error_kind", "permanent"),
                ("next_step", "dead_letter"),
            ]
        ),
        1
    );
    assert_eq!(
        metrics
            .histogram(
                metric::TASK_DURATION.otel_name,
                &[
                    ("worker", "test.worker"),
                    ("lane", "default"),
                    ("outcome", "done")
                ]
            )
            .0,
        1
    );
    assert_eq!(
        metrics
            .histogram(
                metric::TASK_DURATION.otel_name,
                &[
                    ("worker", "test.worker"),
                    ("lane", "default"),
                    ("outcome", "failed")
                ]
            )
            .0,
        1
    );
    assert_eq!(
        metrics
            .histogram(metric::TASK_WAIT_DURATION.otel_name, default)
            .0,
        3
    );
    assert_eq!(metrics.up_down(metric::ACTIVE_SLOTS.otel_name, default), 0);
}

#[tokio::test(start_paused = true)]
async fn detaching_a_task_releases_its_active_slot_before_the_task_ends() {
    let metrics = MetricHarness::new();
    let worker = TestWorker::default().runs(1, [Run::DetachThenSleep(10 * SECOND)]);
    let kit = Testkit::start(
        Engine::builder()
            .config(EngineConfig::default().with_lane(
                LaneId::new("test.worker", Lane::DEFAULT),
                LaneConfig::new(nonzero(1), MINUTE),
            ))
            .meter(&metrics.meter)
            .module(|engine| {
                engine
                    .worker(worker)
                    .planner(TestPlanner::default().with_keys([1]));
            }),
    );

    kit.fire::<TestPlanner>(manual([1])).await;
    tokio::time::sleep(SECOND).await;
    metrics.flush();

    let default = &[("worker", "test.worker"), ("lane", "default")];
    assert_eq!(
        metrics
            .histogram(metric::TASK_WAIT_DURATION.otel_name, default)
            .0,
        1,
        "task must have started and acquired a slot before detaching"
    );
    assert_eq!(metrics.up_down(metric::ACTIVE_SLOTS.otel_name, default), 0);

    kit.run_until_idle().await;
}

#[tokio::test(start_paused = true)]
async fn pool_metrics_record_wait_duration_and_active_permits() {
    let metrics = MetricHarness::new();
    let worker = TestWorker::default()
        .runs(1, [Run::HoldPool("parse", 3 * SECOND)])
        .runs(2, [Run::HoldPool("parse", SECOND)]);
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(
                        LaneId::new("test.worker", Lane::DEFAULT),
                        LaneConfig::new(nonzero(2), MINUTE),
                    )
                    .with_pool("parse", PoolConfig::Local(nonzero(1))),
            )
            .meter(&metrics.meter)
            .module(|engine| {
                engine
                    .pool("parse")
                    .worker(worker)
                    .planner(TestPlanner::default().with_keys([1, 2]));
            }),
    );

    kit.fire::<TestPlanner>(manual([1, 2])).await;
    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;
    metrics.flush();

    let (count, sum) = metrics.histogram(
        metric::POOL_WAIT_DURATION.otel_name,
        &[("pool", "parse"), ("outcome", "acquired")],
    );
    assert_eq!(count, 2);
    assert!(sum >= 3.0, "expected >= 3.0s pool wait, got {sum}");
    assert_eq!(
        metrics.up_down(metric::ACTIVE_POOL_PERMITS.otel_name, &[("pool", "parse")]),
        0
    );
}

#[tokio::test(start_paused = true)]
async fn reconcile_and_replan_metrics_record_runs_durations_and_tasks() {
    let metrics = MetricHarness::new();
    let kit = Testkit::start(Engine::builder().meter(&metrics.meter).module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_keys([1]))
            .reconciler(ReplanReconciler::for_keys([1]));
    }));

    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;
    metrics.flush();

    assert_eq!(
        metrics.counter(
            metric::RECONCILE_RUNS.otel_name,
            &[("reconciler", "replan.reconciler"), ("outcome", "ok")]
        ),
        1
    );
    assert_eq!(
        metrics
            .histogram(
                metric::RECONCILE_DURATION.otel_name,
                &[("reconciler", "replan.reconciler")]
            )
            .0,
        1
    );
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_RUNS.otel_name,
            &[
                ("planner", "test.planner"),
                ("trigger", "manual"),
                ("outcome", "ok"),
            ]
        ),
        1
    );
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_TASKS_SUBMITTED.otel_name,
            &[("planner", "test.planner"), ("trigger", "manual")]
        ),
        1
    );
}

struct FailingDonePlanner;

#[async_trait]
impl Planner for FailingDonePlanner {
    const NAME: &'static str = "failing.done.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::done::<TestWorker>()]
    }

    async fn plan(&self, _ctx: &mut PlanContext, _fired: Fired) -> Result<(), PlanError> {
        Err(anyhow!("the done event could not be planned").into())
    }
}

struct FailingReplanReconciler;

#[async_trait]
impl Reconciler for FailingReplanReconciler {
    const NAME: &'static str = "failing.replan.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        ctx.replan::<FailingDonePlanner>(&Tenant::new("tenant-1"), vec![Key::new("task", 1)])
            .await
    }
}

struct FailingCampaignReconciler;

#[async_trait]
impl Reconciler for FailingCampaignReconciler {
    const NAME: &'static str = "failing.campaign.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        ctx.campaign::<FailingDonePlanner>("rebuild").await
    }
}

#[tokio::test(start_paused = true)]
async fn failing_stream_trigger_metrics_record_retries_and_dropped_events() {
    let metrics = MetricHarness::new();
    let kit = Testkit::start(Engine::builder().meter(&metrics.meter).module(|engine| {
        engine.planner(FailingStreamPlanner);
    }));

    kit.publish_events("items.changed", &[1_u64]).await;
    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;
    metrics.flush();

    assert_eq!(
        metrics.counter(
            metric::TRIGGER_RUNS.otel_name,
            &[
                ("planner", "failing.stream.planner"),
                ("trigger", "stream"),
                ("outcome", "failed"),
            ]
        ),
        5
    );
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_EVENTS_DROPPED.otel_name,
            &[("planner", "failing.stream.planner"), ("trigger", "stream")]
        ),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn failing_done_trigger_labels_runs_and_drops_as_done_not_stream() {
    let metrics = MetricHarness::new();
    let kit = Testkit::start(Engine::builder().meter(&metrics.meter).module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default())
            .planner(FailingDonePlanner);
    }));

    kit.fire::<TestPlanner>(events([1])).await;
    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;
    metrics.flush();

    assert_eq!(
        metrics.counter(
            metric::TRIGGER_RUNS.otel_name,
            &[
                ("planner", "failing.done.planner"),
                ("trigger", "done"),
                ("outcome", "failed"),
            ]
        ),
        5
    );
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_RUNS.otel_name,
            &[("planner", "failing.done.planner"), ("trigger", "stream")]
        ),
        0
    );
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_EVENTS_DROPPED.otel_name,
            &[("planner", "failing.done.planner"), ("trigger", "done")]
        ),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn manual_and_sweep_planner_failures_record_trigger_runs() {
    let metrics = MetricHarness::new();
    let kit = Testkit::start(Engine::builder().meter(&metrics.meter).module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(FailingDonePlanner)
            .reconciler(FailingReplanReconciler)
            .reconciler(FailingCampaignReconciler);
    }));

    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;
    metrics.flush();

    assert_eq!(
        metrics.counter(
            metric::TRIGGER_RUNS.otel_name,
            &[
                ("planner", "failing.done.planner"),
                ("trigger", "manual"),
                ("outcome", "failed"),
            ]
        ),
        1
    );
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_RUNS.otel_name,
            &[
                ("planner", "failing.done.planner"),
                ("trigger", "sweep"),
                ("outcome", "failed"),
            ]
        ),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn pool_wait_histogram_records_timed_out_waits() {
    let metrics = MetricHarness::new();
    let worker = TestWorker::default()
        .runs(1, [Run::HoldPool("storage", 3 * SECOND)])
        .runs(2, [Run::HoldPool("storage", SECOND)]);
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(
                        LaneId::new("test.worker", Lane::DEFAULT),
                        LaneConfig::new(nonzero(2), MINUTE),
                    )
                    .with_pool(
                        "storage",
                        PoolConfig::Cluster(indexing_engine_next::ClusterPoolConfig {
                            cluster: true,
                            per_key: nonzero(1),
                            unknown_key: nonzero(1),
                            max_wait: SECOND,
                        }),
                    ),
            )
            .meter(&metrics.meter)
            .module(|engine| {
                engine
                    .pool("storage")
                    .worker(worker)
                    .planner(TestPlanner::default().with_keys([1, 2]));
            }),
    );

    kit.fire::<TestPlanner>(manual([1, 2])).await;
    tokio::time::sleep(SECOND).await;
    kit.run_until_idle().await;
    metrics.flush();

    let (timed_out_count, timed_out_sum) = metrics.histogram(
        metric::POOL_WAIT_DURATION.otel_name,
        &[("pool", "storage"), ("outcome", "timed_out")],
    );
    assert!(timed_out_count >= 1, "expected timed_out wait");
    assert!(
        timed_out_sum >= 1.0,
        "expected >= 1.0s timed_out wait, got {timed_out_sum}"
    );
}

#[tokio::test(start_paused = true)]
async fn non_run_trigger_errors_are_counted_separately_from_trigger_runs() {
    let metrics = MetricHarness::new();
    let memory = MemoryBackend::default();
    let backend = memory.backend().with_events(Arc::new(FailingEventStream));
    let config = EngineConfig {
        planner: true,
        ..EngineConfig::default()
    };
    let engine = Engine::builder()
        .config(config)
        .meter(&metrics.meter)
        .module(|engine| {
            engine
                .worker(TestWorker::default())
                .planner(FailingDonePlanner);
        })
        .build(backend)
        .expect("engine builds");

    let serve = RunningEngine::start(engine);
    let recorded = wait_until(20, Duration::from_millis(100), || {
        metrics.flush();
        metrics.counter(
            metric::TRIGGER_ERRORS.otel_name,
            &[
                ("planner", "failing.done.planner"),
                ("trigger", "done"),
                ("step", "pull_failed"),
                ("error_kind", "pull_failed"),
            ],
        ) >= 1
    })
    .await;
    let _ = serve.stop().await;

    assert!(recorded, "expected pull_failed trigger error");
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_RUNS.otel_name,
            &[("planner", "failing.done.planner")]
        ),
        0
    );
}

struct FailingInFlight;

#[async_trait]
impl InFlight for FailingInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        Err(anyhow!("ack timeout"))
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        Err(anyhow!("progress timeout"))
    }

    async fn nack(&self, _delay: Duration) -> anyhow::Result<()> {
        Err(anyhow!("nack timeout"))
    }
}

struct OnceFailingSettleStream {
    delivered: AtomicBool,
}

#[async_trait]
impl EventStream for OnceFailingSettleStream {
    async fn publish(&self, _event: StreamEvent) -> anyhow::Result<()> {
        Ok(())
    }

    async fn pull(
        &self,
        _consumer: &EventConsumer,
        _max: usize,
    ) -> anyhow::Result<Vec<EventDelivery>> {
        if self.delivered.swap(true, Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        Ok(vec![EventDelivery {
            event: StreamEvent {
                subject: "slow.items".to_owned(),
                payload: b"1".to_vec(),
                lane: None,
            },
            delivery_count: 1,
            in_flight: Box::new(FailingInFlight),
        }])
    }

    async fn wait_for_ready(&self, _consumer: &EventConsumer) {
        std::future::pending().await
    }
}

struct SlowStreamPlanner;

#[async_trait]
impl Planner for SlowStreamPlanner {
    const NAME: &'static str = "slow.stream.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["slow.items"],
            batch: 1,
            linger: Duration::ZERO,
        }]
    }

    async fn plan(&self, _ctx: &mut PlanContext, _fired: Fired) -> Result<(), PlanError> {
        tokio::time::sleep(30 * SECOND).await;
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn trigger_settle_and_progress_errors_record_trigger_errors() {
    let metrics = MetricHarness::new();
    let memory = MemoryBackend::default();
    let stream = OnceFailingSettleStream {
        delivered: AtomicBool::new(false),
    };
    let backend = memory.backend().with_events(Arc::new(stream));
    let config = EngineConfig {
        planner: true,
        ..EngineConfig::default()
    };
    let engine = Engine::builder()
        .config(config)
        .meter(&metrics.meter)
        .module(|engine| {
            engine.planner(SlowStreamPlanner);
        })
        .build(backend)
        .expect("engine builds");

    let serve = RunningEngine::start(engine);
    let settled = wait_until(40, SECOND, || {
        metrics.flush();
        metrics.counter(
            metric::TRIGGER_ERRORS.otel_name,
            &[
                ("planner", "slow.stream.planner"),
                ("trigger", "stream"),
                ("step", "settle_failed"),
                ("error_kind", "settle_failed"),
            ],
        ) >= 1
    })
    .await;
    let _ = serve.stop().await;

    assert!(settled, "expected settle_failed trigger error");
    assert!(
        metrics.counter(
            metric::TRIGGER_ERRORS.otel_name,
            &[
                ("planner", "slow.stream.planner"),
                ("trigger", "stream"),
                ("step", "settle_failed"),
                ("error_kind", "ack_progress_failed"),
            ],
        ) >= 1,
        "expected ack_progress_failed trigger error during slow plan"
    );
}
