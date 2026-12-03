mod support;

use std::time::Duration;

use async_trait::async_trait;
use indexing_engine_next::backend::Backend;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{
    BuildError, Engine, EngineConfig, LaneConfig, LaneId, MAX_TASK_AGE, PoolConfig,
};
use support::{DownstreamPlanner, TestPlanner, TestWorker, nonzero};

struct FirstStatusWriter;

struct SecondStatusWriter;

#[async_trait]
impl Reconciler for FirstStatusWriter {
    const NAME: &'static str = "first.status.writer";
    const WRITES: &'static [&'static str] = &["task_status"];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, _: &ReconcileContext) -> Result<(), ReconcileError> {
        Ok(())
    }
}

#[async_trait]
impl Reconciler for SecondStatusWriter {
    const NAME: &'static str = "second.status.writer";
    const WRITES: &'static [&'static str] = &["task_status"];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, _: &ReconcileContext) -> Result<(), ReconcileError> {
        Ok(())
    }
}

fn build_test_flow(config: EngineConfig) -> Option<BuildError> {
    Engine::builder()
        .config(config)
        .module(|engine| {
            engine
                .worker(TestWorker::default())
                .planner(TestPlanner::default());
        })
        .build(memory_backend())
        .err()
}

fn memory_backend() -> Backend {
    MemoryBackend::default().backend()
}

fn lane() -> LaneConfig {
    LaneConfig::new(nonzero(4), Duration::from_secs(60))
}

#[test]
fn a_name_must_be_lowercase_parts_joined_by_dots() {
    for name in [
        "",
        "parse/big",
        "parse big",
        "Parse",
        "parse..big",
        ".parse",
        "parse*",
        "parse-big",
    ] {
        let built = Engine::builder()
            .module(|engine| {
                engine.pool(name);
            })
            .build(memory_backend());

        assert_eq!(
            built.err(),
            Some(BuildError::InvalidName {
                kind: "pool",
                name: name.to_owned()
            })
        );
    }
}

#[test]
fn two_workers_must_not_share_a_name() {
    let built = Engine::builder()
        .module(|engine| {
            engine
                .worker(TestWorker::default())
                .worker(TestWorker::default());
        })
        .build(memory_backend());

    assert_eq!(
        built.err(),
        Some(BuildError::DuplicateName {
            kind: "worker",
            name: "test.worker".to_owned()
        })
    );
}

#[test]
fn a_config_lane_must_belong_to_a_registered_worker() {
    let config =
        EngineConfig::default().with_lane(LaneId::new("unknown.worker", Lane::DEFAULT), lane());

    assert_eq!(
        build_test_flow(config),
        Some(BuildError::UnknownLaneWorker {
            lane: LaneId::new("unknown.worker", Lane::DEFAULT)
        })
    );
}

#[test]
fn an_on_timeout_lane_must_belong_to_the_same_worker() {
    let config = EngineConfig::default().with_lane(
        LaneId::new("test.worker", Lane::DEFAULT),
        lane().on_timeout(LaneId::new("downstream.worker", Lane::new("big"))),
    );

    assert_eq!(
        build_test_flow(config),
        Some(BuildError::UnknownTimeoutLane {
            lane: LaneId::new("test.worker", Lane::DEFAULT),
            on_timeout: LaneId::new("downstream.worker", Lane::new("big"))
        })
    );
}

#[test]
fn a_lane_max_age_must_stay_below_the_max_task_age() {
    let too_old = MAX_TASK_AGE;
    let config = EngineConfig::default().with_lane(
        LaneId::new("test.worker", Lane::DEFAULT),
        lane().max_age(too_old),
    );

    assert_eq!(
        build_test_flow(config),
        Some(BuildError::LaneOlderThanMaxTaskAge {
            lane: LaneId::new("test.worker", Lane::DEFAULT),
            max_age: too_old,
        })
    );
}

#[test]
fn a_config_pool_must_be_registered_by_a_module() {
    let config = EngineConfig::default().with_pool("parse", PoolConfig::Pod(nonzero(4)));

    assert_eq!(
        build_test_flow(config),
        Some(BuildError::UnregisteredPool {
            pool: "parse".to_owned()
        })
    );
}

struct EmptyBatchPlanner;

#[async_trait]
impl Planner for EmptyBatchPlanner {
    const NAME: &'static str = "empty.batch.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["tasks.changed"],
            batch: 0,
            linger: Duration::from_secs(1),
        }]
    }

    async fn plan(&self, _: &mut PlanContext, _: Fired) -> Result<(), PlanError> {
        Ok(())
    }
}

#[test]
fn a_stream_trigger_must_take_at_least_one_event_at_a_time() {
    let built = Engine::builder()
        .module(|engine| {
            engine.planner(EmptyBatchPlanner);
        })
        .build(memory_backend());

    assert_eq!(
        built.err(),
        Some(BuildError::EmptyTriggerBatch {
            planner: "empty.batch.planner"
        })
    );
}

#[test]
fn a_done_trigger_must_wait_on_a_registered_worker() {
    let built = Engine::builder()
        .module(|engine| {
            engine.planner(DownstreamPlanner::default());
        })
        .build(memory_backend());

    assert_eq!(
        built.err(),
        Some(BuildError::UnregisteredDoneSource {
            planner: "downstream.planner",
            worker: "test.worker"
        })
    );
}

#[test]
fn two_reconcilers_must_not_write_one_table() {
    let built = Engine::builder()
        .module(|engine| {
            engine
                .reconciler(FirstStatusWriter)
                .reconciler(SecondStatusWriter);
        })
        .build(memory_backend());

    assert_eq!(
        built.err(),
        Some(BuildError::SharedWrite {
            table: "task_status",
            first: "first.status.writer",
            second: "second.status.writer"
        })
    );
}

#[test]
fn a_planner_that_fires_on_events_needs_a_backend_with_an_event_stream() {
    let backend = Backend {
        events: None,
        ..memory_backend()
    };

    let built = Engine::builder()
        .module(|engine| {
            engine
                .worker(TestWorker::default())
                .planner(DownstreamPlanner::default());
        })
        .build(backend);

    assert_eq!(
        built.err(),
        Some(BuildError::NoEventStream {
            planner: "downstream.planner"
        })
    );
}
