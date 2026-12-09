use std::sync::Arc;

use indexing_engine_next::ledger::LedgerEntry;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::testkit::{InterceptLedger, Testkit};
use indexing_engine_next::{Engine, EngineConfig, LaneConfig, LaneId};
use orbit_observability::indexer::engine_next as metric;
use tokio::sync::Notify;

use crate::support::{
    BIG, DownstreamPlanner, DownstreamWorker, ExclusivePlanner, ExclusiveWorker, MINUTE,
    MetricHarness, Run, TestPlanner, TestWorker, big_lane, events, nonzero, sweep,
};

#[tokio::test(start_paused = true)]
async fn a_submit_runs_in_the_lane_that_its_planner_picks() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_lane(1, BIG));
    }));

    kit.fire::<TestPlanner>(events([1])).await;

    assert_eq!(kit.timeline(), ["0s test.worker/big task:1 submitted"]);
}

#[tokio::test(start_paused = true)]
async fn a_submit_with_no_lane_runs_in_the_default_lane() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([1])).await;

    assert_eq!(kit.timeline(), ["0s test.worker/default task:1 submitted"]);
}

#[tokio::test(start_paused = true)]
async fn a_submit_during_a_sweep_runs_in_the_backfill_lane_whatever_lane_its_planner_picks() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_keys([1]).with_lane(1, BIG));
    }));

    kit.fire::<TestPlanner>(sweep()).await;

    assert_eq!(kit.timeline(), ["0s test.worker/backfill task:1 submitted"]);
}

#[tokio::test(start_paused = true)]
async fn a_submit_from_a_done_event_runs_in_the_lane_of_the_source_task() {
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(LaneId::new(TestWorker::NAME, BIG), big_lane())
                    .with_lane(LaneId::new(DownstreamWorker::NAME, BIG), big_lane()),
            )
            .module(|engine| {
                engine
                    .worker(TestWorker::default())
                    .planner(TestPlanner::default().with_lane(1, BIG))
                    .worker(DownstreamWorker)
                    .planner(DownstreamPlanner::default());
            }),
    );

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/big task:1 submitted",
            "0s test.worker/big task:1 started attempt 1",
            "0s test.worker/big task:1 done",
            "0s downstream.worker/big task:1 submitted",
            "0s downstream.worker/big task:1 started attempt 1",
            "0s downstream.worker/big task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_submit_from_a_done_event_runs_in_the_lane_that_its_planner_picks() {
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(LaneId::new(TestWorker::NAME, BIG), big_lane())
                    .with_lane(LaneId::new(DownstreamWorker::NAME, BIG), big_lane()),
            )
            .module(|engine| {
                engine
                    .worker(TestWorker::default())
                    .planner(TestPlanner::default().with_lane(1, BIG))
                    .worker(DownstreamWorker)
                    .planner(DownstreamPlanner::in_lane(Lane::DEFAULT));
            }),
    );

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/big task:1 submitted",
            "0s test.worker/big task:1 started attempt 1",
            "0s test.worker/big task:1 done",
            "0s downstream.worker/default task:1 submitted",
            "0s downstream.worker/default task:1 started attempt 1",
            "0s downstream.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_spawned_child_runs_in_the_lane_of_its_parent() {
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default().with_lane(LaneId::new(TestWorker::NAME, BIG), big_lane()),
            )
            .module(|engine| {
                engine
                    .worker(TestWorker::default().runs(1, [Run::Spawn(vec![2, 3])]))
                    .planner(TestPlanner::default().with_lane(1, BIG));
            }),
    );

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/big task:1 submitted",
            "0s test.worker/big task:1 started attempt 1",
            "0s test.worker/big task:2 submitted",
            "0s test.worker/big task:3 submitted",
            "0s test.worker/big task:1 done",
            "0s test.worker/big task:2 started attempt 1",
            "0s test.worker/big task:2 done",
            "0s test.worker/big task:3 started attempt 1",
            "0s test.worker/big task:3 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_lane_slot_stays_held_until_settle_finishes() {
    let memory = MemoryBackend::default();
    let metrics = MetricHarness::new();
    let settle_entered = Arc::new(Notify::new());
    let finish_settle = Arc::new(Notify::new());
    let ledger = InterceptLedger::on_record(memory.ledger(), {
        let settle_entered = Arc::clone(&settle_entered);
        let finish_settle = Arc::clone(&finish_settle);
        move |entry, inner| {
            let settle_entered = Arc::clone(&settle_entered);
            let finish_settle = Arc::clone(&finish_settle);
            async move {
                if matches!(entry, LedgerEntry::TaskEnded(_)) {
                    settle_entered.notify_one();
                    finish_settle.notified().await;
                }
                inner.record(entry).await
            }
        }
    });
    let config = EngineConfig::default().with_lane(
        LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT),
        LaneConfig::new(nonzero(1), MINUTE),
    );
    let backend = memory.backend();
    let kit = Testkit::start_on(
        Engine::builder()
            .config(config)
            .ledger(ledger)
            .meter(&metrics.meter)
            .module(|engine| {
                engine
                    .worker(ExclusiveWorker::default())
                    .planner(ExclusivePlanner::default());
            }),
        memory,
        backend,
    );

    kit.fire::<ExclusivePlanner>(events([1])).await;
    settle_entered.notified().await;
    metrics.flush();
    assert_eq!(
        metrics.up_down(
            metric::ACTIVE_SLOTS.otel_name,
            &[("worker", ExclusiveWorker::NAME), ("lane", "default")]
        ),
        1,
        "lane slot must remain held while settle is still running"
    );

    finish_settle.notify_one();
    kit.run_until_idle().await;
    metrics.flush();
    assert_eq!(
        metrics.up_down(
            metric::ACTIVE_SLOTS.otel_name,
            &[("worker", ExclusiveWorker::NAME), ("lane", "default")]
        ),
        0
    );
}
