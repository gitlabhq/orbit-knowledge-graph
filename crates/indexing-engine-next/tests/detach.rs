mod support;

use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::{Engine, EngineConfig, LaneId, Worker};
use indexing_engine_next::{Lane, LaneConfig};
use support::{
    ExclusivePlanner, ExclusiveWorker, MINUTE, Run, SECOND, TestPlanner, TestWorker, events,
    nonzero,
};

#[tokio::test(start_paused = true)]
async fn a_detached_run_frees_its_slot_for_the_next_task() {
    let worker = TestWorker::default().runs(1, [Run::DetachThenSleep(10 * SECOND)]);
    let kit = Testkit::start(
        Engine::builder()
            .config(EngineConfig::default().with_lane(
                LaneId::new(TestWorker::NAME, Lane::DEFAULT),
                LaneConfig::new(nonzero(1), MINUTE),
            ))
            .module(|engine| {
                engine.worker(worker).planner(TestPlanner::default());
            }),
    );

    kit.fire::<TestPlanner>(events([1, 2])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:2 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:2 started attempt 1",
            "0s test.worker/default task:2 done",
            "10s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_detached_run_still_counts_toward_the_lane_timeout() {
    let worker = TestWorker::default().runs(1, [Run::DetachThenSleep(10 * SECOND), Run::Done]);
    let kit = Testkit::start(
        Engine::builder()
            .config(EngineConfig::default().with_lane(
                LaneId::new(TestWorker::NAME, Lane::DEFAULT),
                LaneConfig::new(nonzero(1), 5 * SECOND),
            ))
            .module(|engine| {
                engine.worker(worker).planner(TestPlanner::default());
            }),
    );

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "5s test.worker/default task:1 timed out, retry in 1s",
            "6s test.worker/default task:1 started attempt 2",
            "6s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_detached_exclusive_run_keeps_its_lease_until_it_returns() {
    let worker = ExclusiveWorker::default().runs(1, [Run::DetachThenSleep(10 * SECOND)]);
    let kit = Testkit::start(
        Engine::builder()
            .config(EngineConfig::default().with_lane(
                LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT),
                LaneConfig::new(nonzero(2), MINUTE),
            ))
            .module(|engine| {
                engine.worker(worker).planner(ExclusivePlanner::default());
            }),
    );

    kit.fire::<ExclusivePlanner>(events([1])).await;
    tokio::time::sleep(SECOND).await;
    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s exclusive.worker/default task:1 submitted",
            "0s exclusive.worker/default task:1 started attempt 1",
            "1s exclusive.worker/default task:1 submitted",
            "10s exclusive.worker/default task:1 done",
            "21s exclusive.worker/default task:1 started attempt 1",
            "21s exclusive.worker/default task:1 done",
        ]
    );
}
