mod support;

use anyhow::anyhow;
use indexing_engine_next::ledger::LogLedger;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::{Engine, EngineConfig, LaneId, TaskId};
use uuid::Uuid;

use support::{BIG, Run, TestPlanner, TestWorker, big_lane, events, task_key, tenant};

fn input_is_corrupt() -> Run {
    Run::Error(TaskError::permanent(anyhow!("the input is corrupt")))
}

fn replay_flow(worker: TestWorker) -> Testkit {
    let big = LaneId::new(TestWorker::NAME, BIG);
    let config = EngineConfig::default().with_lane(big, big_lane());
    Testkit::start(Engine::builder().config(config).module(|engine| {
        engine
            .worker(worker)
            .planner(TestPlanner::default().with_lane(1, BIG));
    }))
}

async fn dead_letter_task_1(kit: &Testkit) -> TaskId {
    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;
    kit.find_tasks::<TestWorker>()[0].task
}

#[tokio::test(start_paused = true)]
async fn a_replayed_dead_letter_runs_its_input_again_on_its_lane_in_a_new_job() {
    let kit = replay_flow(TestWorker::default().runs(1, [input_is_corrupt()]));
    let dead = dead_letter_task_1(&kit).await;

    kit.replay(&tenant(), dead)
        .await
        .expect("the dead letter replays");
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/big task:1 submitted",
            "0s test.worker/big task:1 started attempt 1",
            "0s test.worker/big task:1 permanent, dead-letter as permanent: the input is corrupt",
            "0s test.worker/big task:1 submitted",
            "0s test.worker/big task:1 started attempt 1",
            "0s test.worker/big task:1 done",
        ]
    );
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_done());
}

#[tokio::test(start_paused = true)]
async fn a_replay_records_the_task_that_it_replays() {
    let kit = replay_flow(TestWorker::default().runs(1, [input_is_corrupt()]));
    let dead = dead_letter_task_1(&kit).await;

    let replay = kit
        .replay(&tenant(), dead)
        .await
        .expect("the dead letter replays");
    kit.run_until_idle().await;

    let tasks = kit.find_tasks::<TestWorker>();
    assert_eq!(tasks[1].task, replay);
    assert_eq!(tasks[1].replay_of, Some(dead));
}

#[tokio::test(start_paused = true)]
async fn a_tenant_does_not_replay_a_task_of_another_tenant() {
    let kit = replay_flow(TestWorker::default().runs(1, [input_is_corrupt()]));
    let dead = dead_letter_task_1(&kit).await;

    let replayed = kit.replay(&Tenant::new("tenant-2"), dead).await;

    let message = replayed.err().map(|error| error.to_string());
    assert_eq!(
        message,
        Some(format!(
            "the ledger has no task {} of the tenant tenant-2",
            dead.as_uuid()
        ))
    );
}

#[tokio::test(start_paused = true)]
async fn a_replay_on_a_ledger_that_keeps_no_tasks_fails() {
    let kit = Testkit::start(Engine::builder().ledger(LogLedger).module(|engine| {
        engine.worker(TestWorker::default());
    }));

    let replayed = kit.replay(&tenant(), TaskId::new(Uuid::from_u128(7))).await;

    let message = replayed.err().map(|error| error.to_string());
    assert_eq!(message, Some("the log ledger keeps no tasks".to_owned()));
}
