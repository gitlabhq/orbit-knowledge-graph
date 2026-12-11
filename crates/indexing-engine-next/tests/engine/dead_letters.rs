use std::time::{Duration, UNIX_EPOCH};

use anyhow::anyhow;
use indexing_engine_next::backend::DeadLetter;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::{Engine, EngineConfig, JobId, LaneConfig, LaneId, TaskId};
use uuid::Uuid;

use crate::support::{
    HOUR, MINUTE, Run, TestPlanner, TestWorker, events, nonzero, task_key, tenant,
};

#[tokio::test(start_paused = true)]
async fn a_permanent_error_publishes_a_dead_letter_with_its_original_input() {
    let worker = TestWorker::default().runs(
        42,
        [Run::Error(TaskError::permanent(anyhow!(
            "the input is corrupt"
        )))],
    );
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([42])).await;
    kit.run_until_idle().await;

    let letters = kit.find_dead_letters::<TestWorker>();
    let [letter] = letters.as_slice() else {
        panic!("expected 1 dead letter, got {letters:?}");
    };
    assert_eq!(letter.worker, TestWorker::NAME);
    assert_eq!(letter.lane, Lane::DEFAULT);
    assert_eq!(letter.tenant, tenant());
    assert_eq!(letter.key, task_key(42));
    assert_eq!(letter.attempts, 1);
    assert_eq!(letter.moves, 0);
    assert_eq!(letter.class, "permanent");
    assert_eq!(letter.reason, "the input is corrupt");
    assert!(letter.failed_at >= letter.submitted_at);
    let decoded: u64 = serde_json::from_slice(&letter.input).expect("input decodes back");
    assert_eq!(decoded, 42);
}

#[tokio::test(start_paused = true)]
async fn exhausted_retries_publish_one_dead_letter_with_all_attempts() {
    let fail = || Run::Error(anyhow!("the store did not answer").into());
    let worker = TestWorker::default().runs(7, (0..5).map(|_| fail()));
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([7])).await;
    kit.run_until_idle().await;

    let letters = kit.find_dead_letters::<TestWorker>();
    let [letter] = letters.as_slice() else {
        panic!("expected 1 dead letter, got {letters:?}");
    };
    assert_eq!(letter.key, task_key(7));
    assert_eq!(letter.attempts, 5);
    assert_eq!(letter.class, "failed");
    assert_eq!(letter.reason, "the store did not answer");
}

#[tokio::test(start_paused = true)]
async fn an_expired_task_publishes_a_dead_letter_as_expired() {
    let lane = LaneConfig::new(nonzero(1), MINUTE).max_age(HOUR);
    let not_ready = || Run::Error(TaskError::defer(20 * MINUTE, "not_ready"));
    let worker = TestWorker::default().runs(3, (0..4).map(|_| not_ready()));
    let config =
        EngineConfig::default().with_lane(LaneId::new(TestWorker::NAME, Lane::DEFAULT), lane);
    let kit = Testkit::start(Engine::builder().config(config).module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([3])).await;
    kit.run_until_idle().await;

    let letters = kit.find_dead_letters::<TestWorker>();
    let [letter] = letters.as_slice() else {
        panic!("expected 1 dead letter, got {letters:?}");
    };
    assert_eq!(letter.key, task_key(3));
    assert_eq!(letter.attempts, 1);
    assert_eq!(letter.class, "expired");
    assert!(letter.reason.contains("1h"), "{}", letter.reason);
}

#[tokio::test(start_paused = true)]
async fn completed_tasks_publish_no_dead_letters() {
    let worker = TestWorker::default()
        .runs(1, [Run::Done])
        .runs(2, [Run::NoChange]);
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([1, 2])).await;
    kit.run_until_idle().await;

    assert!(kit.list_dead_letters().is_empty());
}

#[test]
fn dead_letter_serializes_input_as_embedded_json_and_round_trips() {
    let letter = DeadLetter {
        task: TaskId::new(Uuid::from_u128(1)),
        job: JobId::new(Uuid::from_u128(2)),
        tenant: tenant(),
        worker: TestWorker::NAME.to_owned(),
        key: task_key(9),
        lane: Lane::DEFAULT,
        submitted_at: UNIX_EPOCH + Duration::from_secs(10),
        failed_at: UNIX_EPOCH + Duration::from_secs(20),
        attempts: 5,
        moves: 1,
        class: "failed".to_owned(),
        reason: "boom".to_owned(),
        input: br#"{"id":9}"#.to_vec(),
    };

    let json = serde_json::to_value(&letter).expect("dead letter serializes to JSON");
    assert_eq!(json["input"], serde_json::json!({ "id": 9 }));
    let decoded: DeadLetter =
        serde_json::from_value(json).expect("dead letter deserializes from JSON");
    assert_eq!(decoded, letter);
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_truncates_an_oversized_reason_on_a_utf8_boundary() {
    let oversized = format!("a{}", "é".repeat(3_000));
    let worker =
        TestWorker::default().runs(11, [Run::Error(TaskError::permanent(anyhow!(oversized)))]);
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([11])).await;
    kit.run_until_idle().await;

    let letters = kit.find_dead_letters::<TestWorker>();
    let [letter] = letters.as_slice() else {
        panic!("expected 1 dead letter, got {letters:?}");
    };
    assert!(
        letter.reason.len() <= 4_096,
        "dead letter reason must stay capped, got {} bytes",
        letter.reason.len()
    );
    assert!(letter.reason.starts_with("aé"));
    assert!(letter.reason.ends_with("..."));
}

#[tokio::test(start_paused = true)]
async fn memory_dead_letter_queue_deduplicates_only_within_its_window() {
    let memory = indexing_engine_next::testkit::memory::MemoryBackend::default();
    let backend = memory.backend();
    let letter = DeadLetter {
        task: TaskId::new(Uuid::from_u128(55)),
        job: JobId::new(Uuid::from_u128(56)),
        tenant: tenant(),
        worker: TestWorker::NAME.to_owned(),
        key: task_key(55),
        lane: Lane::DEFAULT,
        submitted_at: UNIX_EPOCH + Duration::from_secs(1),
        failed_at: UNIX_EPOCH + Duration::from_secs(2),
        attempts: 1,
        moves: 0,
        class: "permanent".to_owned(),
        reason: "bad input".to_owned(),
        input: br#"{"id":55}"#.to_vec(),
    };

    backend
        .dead_letters
        .publish(letter.clone())
        .await
        .expect("first publish succeeds");
    tokio::time::sleep(Duration::from_secs(23 * 60 * 60)).await;
    backend
        .dead_letters
        .publish(letter.clone())
        .await
        .expect("publish within window deduplicates");
    assert_eq!(memory.list_dead_letters().len(), 1);

    tokio::time::sleep(Duration::from_secs(2 * 60 * 60)).await;
    backend
        .dead_letters
        .publish(letter)
        .await
        .expect("publish after window stores a new entry");
    assert_eq!(memory.list_dead_letters().len(), 2);
}
