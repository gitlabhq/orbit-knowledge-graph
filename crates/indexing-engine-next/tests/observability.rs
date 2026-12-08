mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use orbit_observability::indexer::engine_next as metric;

use indexing_engine_next::event::{EngineEvent, MetricsObserver, Observer, SlotStep};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::{Engine, EngineConfig, LaneConfig, LaneId, PoolConfig};
use support::{
    MINUTE, ReplanReconciler, Run, SECOND, TestPlanner, TestWorker, events, manual, nonzero,
};

struct MetricHarness {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
    observer: MetricsObserver,
}

impl MetricHarness {
    fn new() -> Self {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        let meter = provider.meter("test");
        let observer = MetricsObserver::with_meter(&meter);
        Self {
            provider,
            exporter,
            observer,
        }
    }

    fn flush(&self) {
        self.provider
            .force_flush()
            .expect("the meter provider flushes");
    }

    fn counter(&self, name: &str, expected: &[(&str, &str)]) -> u64 {
        let mut total = 0;
        for resource in self.exporter.get_finished_metrics().unwrap() {
            for scope in resource.scope_metrics() {
                for m in scope.metrics().filter(|m| m.name() == name) {
                    if let AggregatedMetrics::U64(MetricData::Sum(sum)) = m.data() {
                        for point in sum.data_points() {
                            if attrs_match(point.attributes(), expected) {
                                total += point.value();
                            }
                        }
                    }
                }
            }
        }
        total
    }

    fn up_down(&self, name: &str, expected: &[(&str, &str)]) -> i64 {
        let mut total = 0;
        for resource in self.exporter.get_finished_metrics().unwrap() {
            for scope in resource.scope_metrics() {
                for m in scope.metrics().filter(|m| m.name() == name) {
                    if let AggregatedMetrics::I64(MetricData::Sum(sum)) = m.data() {
                        for point in sum.data_points() {
                            if attrs_match(point.attributes(), expected) {
                                total += point.value();
                            }
                        }
                    }
                }
            }
        }
        total
    }

    fn histogram(&self, name: &str, expected: &[(&str, &str)]) -> (u64, f64) {
        let mut count = 0;
        let mut sum = 0.0;
        for resource in self.exporter.get_finished_metrics().unwrap() {
            for scope in resource.scope_metrics() {
                for m in scope.metrics().filter(|m| m.name() == name) {
                    if let AggregatedMetrics::F64(MetricData::Histogram(hist)) = m.data() {
                        for point in hist.data_points() {
                            if attrs_match(point.attributes(), expected) {
                                count += point.count();
                                sum += point.sum();
                            }
                        }
                    }
                }
            }
        }
        (count, sum)
    }
}

fn attrs_match<'a>(
    mut attrs: impl Iterator<Item = &'a opentelemetry::KeyValue>,
    expected: &[(&str, &str)],
) -> bool {
    let pairs: Vec<(&str, String)> = attrs
        .by_ref()
        .map(|kv| (kv.key.as_str(), kv.value.as_str().into_owned()))
        .collect();
    expected.iter().all(|(key, value)| {
        pairs
            .iter()
            .any(|(actual_key, actual_val)| actual_key == key && actual_val == value)
    })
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

#[derive(Clone, Default)]
struct RecordedSlots {
    steps: Arc<Mutex<Vec<SlotStep>>>,
}

impl Observer for RecordedSlots {
    fn observe(&self, event: &EngineEvent) {
        if let EngineEvent::Slot(slot) = event {
            self.steps.lock().unwrap().push(slot.step);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn task_metrics_record_submits_outcomes_rows_durations_and_failures() {
    let metrics = MetricHarness::new();
    let worker = TestWorker::default()
        .runs(1, [Run::DoneWithRows("nodes", 42)])
        .runs(2, [Run::NoChange])
        .runs(3, [Run::Error(TaskError::permanent(anyhow!("bad input")))]);
    let kit = Testkit::start(Engine::builder().observer(metrics.observer.clone()).module(
        |engine| {
            engine.worker(worker).planner(TestPlanner::default());
        },
    ));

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
    let slots = RecordedSlots::default();
    let worker = TestWorker::default().runs(1, [Run::DetachThenSleep(10 * SECOND)]);
    let kit = Testkit::start(
        Engine::builder()
            .config(EngineConfig::default().with_lane(
                LaneId::new("test.worker", Lane::DEFAULT),
                LaneConfig::new(nonzero(1), MINUTE),
            ))
            .observer(metrics.observer.clone())
            .observer(slots.clone())
            .module(|engine| {
                engine
                    .worker(worker)
                    .planner(TestPlanner::default().with_keys([1]));
            }),
    );

    kit.fire::<TestPlanner>(manual([1])).await;
    tokio::time::sleep(SECOND).await;
    metrics.flush();

    assert_eq!(
        *slots.steps.lock().unwrap(),
        vec![SlotStep::Acquired, SlotStep::Released]
    );
    assert_eq!(
        metrics.up_down(
            metric::ACTIVE_SLOTS.otel_name,
            &[("worker", "test.worker"), ("lane", "default")]
        ),
        0
    );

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
            .observer(metrics.observer.clone())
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

    let (count, sum) =
        metrics.histogram(metric::POOL_WAIT_DURATION.otel_name, &[("pool", "parse")]);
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
    let kit = Testkit::start(Engine::builder().observer(metrics.observer.clone()).module(
        |engine| {
            engine
                .worker(TestWorker::default())
                .planner(TestPlanner::default().with_keys([1]))
                .reconciler(ReplanReconciler::for_keys([1]));
        },
    ));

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

#[tokio::test(start_paused = true)]
async fn failing_stream_trigger_metrics_record_retries_and_dropped_events() {
    let metrics = MetricHarness::new();
    let kit = Testkit::start(Engine::builder().observer(metrics.observer.clone()).module(
        |engine| {
            engine.planner(FailingStreamPlanner);
        },
    ));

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
                ("outcome", "plan_failed"),
            ]
        ),
        4
    );
    assert_eq!(
        metrics.counter(
            metric::TRIGGER_EVENTS_DROPPED.otel_name,
            &[("planner", "failing.stream.planner")]
        ),
        1
    );
}
