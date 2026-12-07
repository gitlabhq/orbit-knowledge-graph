mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::backend::{Backend, Delivery, TaskMessage, TaskQueue};
use indexing_engine_next::ledger::{JobSummary, Ledger, LedgerEntry, TaskEnd};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{Engine, EngineConfig, TaskId};
use indexing_engine_next::{LaneConfig, LaneId, MAX_TASK_AGE};
use parking_lot::Mutex;

use support::{
    BIG, ExclusivePlanner, ExclusiveWorker, HOUR, MINUTE, Run, SECOND, TestPlanner, TestWorker,
    big_lane, events, nonzero, task_key, tenant,
};

struct RenameFirstWorker {
    queue: Arc<dyn TaskQueue>,
    renamed: AtomicBool,
}

#[async_trait]
impl TaskQueue for RenameFirstWorker {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        self.queue.publish(message).await
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        let mut deliveries = self.queue.pull(lane, max).await?;
        if let Some(first) = deliveries.first_mut()
            && !self.renamed.swap(true, Ordering::SeqCst)
        {
            first.message.worker = "future.worker".to_owned();
        }
        Ok(deliveries)
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        self.queue.wait_for_ready(lane).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        self.queue.wait_until_closed().await
    }
}

struct RecordingLedger {
    inner: Arc<dyn Ledger>,
    submitted: Arc<Mutex<Vec<TaskId>>>,
    ended: Arc<Mutex<Vec<TaskId>>>,
}

#[async_trait]
impl Ledger for RecordingLedger {
    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()> {
        match &entry {
            LedgerEntry::TaskSubmitted { task, .. } => self.submitted.lock().push(*task),
            LedgerEntry::TaskEnded(end) => self.ended.lock().push(end.task),
        }
        self.inner.record(entry).await
    }

    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        self.inner.last_job(tenant, worker, key).await
    }

    async fn task_end(&self, tenant: &Tenant, task: TaskId) -> anyhow::Result<Option<TaskEnd>> {
        self.inner.task_end(tenant, task).await
    }
}

fn store_did_not_answer() -> Run {
    Run::Error(anyhow!("the store did not answer").into())
}

fn test_flow(worker: TestWorker) -> Testkit {
    start_test_flow(worker, EngineConfig::default())
}

fn test_flow_with_default_lane(worker: TestWorker, lane: LaneConfig) -> Testkit {
    let default = LaneId::new(TestWorker::NAME, Lane::DEFAULT);
    start_test_flow(worker, EngineConfig::default().with_lane(default, lane))
}

fn start_test_flow(worker: TestWorker, config: EngineConfig) -> Testkit {
    let config = config.with_lane(LaneId::new(TestWorker::NAME, BIG), big_lane());
    Testkit::start(Engine::builder().config(config).module(|engine| {
        engine
            .worker(worker)
            .planner(TestPlanner::default().with_lane(3, BIG));
    }))
}

#[tokio::test(start_paused = true)]
async fn an_error_retries_after_1s_10s_1m_and_5m_then_dead_letters_and_fails_its_job() {
    let worker = TestWorker::default().runs(1, (0..5).map(|_| store_did_not_answer()));
    let kit = test_flow(worker);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 failed, retry in 1s",
            "1s test.worker/default task:1 started attempt 2",
            "1s test.worker/default task:1 failed, retry in 10s",
            "11s test.worker/default task:1 started attempt 3",
            "11s test.worker/default task:1 failed, retry in 1m",
            "1m11s test.worker/default task:1 started attempt 4",
            "1m11s test.worker/default task:1 failed, retry in 5m",
            "6m11s test.worker/default task:1 started attempt 5",
            "6m11s test.worker/default task:1 failed, dead-letter as failed: the store did not answer",
        ]
    );
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_failed());
    assert_eq!(kit.count_progress_entries(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_succeeds_finishes_the_task() {
    let worker = TestWorker::default().runs(1, [store_did_not_answer(), Run::Done]);
    let kit = test_flow(worker);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 failed, retry in 1s",
            "1s test.worker/default task:1 started attempt 2",
            "1s test.worker/default task:1 done",
        ]
    );
    assert_eq!(kit.count_progress_entries(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_permanent_error_dead_letters_at_once_and_fails_its_job() {
    let corrupt = TaskError::permanent(anyhow!("the input is corrupt"));
    let worker = TestWorker::default().runs(1, [Run::Error(corrupt)]);
    let kit = test_flow(worker);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 permanent, dead-letter as permanent: the input is corrupt",
        ]
    );
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_failed());
}

#[tokio::test(start_paused = true)]
async fn a_deferred_task_comes_back_after_its_delay_and_uses_no_attempt() {
    let not_ready = || Run::Error(TaskError::defer(30 * SECOND, "not_ready"));
    let worker = TestWorker::default().runs(1, [not_ready(), not_ready()]);
    let kit = test_flow(worker);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 deferred, redeliver in 30s",
            "30s test.worker/default task:1 started attempt 1",
            "30s test.worker/default task:1 deferred, redeliver in 30s",
            "1m test.worker/default task:1 started attempt 1",
            "1m test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_throttle_pauses_only_its_own_lane_until_the_delay_ends_and_uses_no_attempt() {
    let store_busy = TaskError::throttle(MINUTE, "store_busy");
    let worker = TestWorker::default().runs(1, [Run::Error(store_busy)]);
    let kit = test_flow(worker);

    kit.fire::<TestPlanner>(events([1, 2, 3])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:2 submitted",
            "0s test.worker/big task:3 submitted",
            "0s test.worker/big task:3 started attempt 1",
            "0s test.worker/big task:3 done",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 throttled, pause the lane for 1m",
            "1m test.worker/default task:1 started attempt 1",
            "1m test.worker/default task:1 done",
            "1m test.worker/default task:2 started attempt 1",
            "1m test.worker/default task:2 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_incompatible_task_is_redelivered_and_uses_no_attempt() {
    let new_format = TaskError::incompatible("new_input_format");
    let worker = TestWorker::default().runs(1, [Run::Error(new_format)]);
    let kit = test_flow(worker);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 incompatible, redeliver in 30s",
            "30s test.worker/default task:1 started attempt 1",
            "30s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_task_moves_to_its_on_timeout_lane_and_uses_an_attempt() {
    let lane = LaneConfig::new(nonzero(1), SECOND).on_timeout(BIG);
    let worker = TestWorker::default().runs(1, [Run::Sleep(5 * SECOND)]);
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "1s test.worker/default task:1 timed out, move to big",
            "1s test.worker/big task:1 started attempt 2",
            "1s test.worker/big task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_exclusive_task_keeps_its_attempts_on_its_on_timeout_lane() {
    let lane = LaneConfig::new(nonzero(1), SECOND).on_timeout(BIG);
    let worker = ExclusiveWorker::default().runs(
        1,
        [Run::Sleep(5 * SECOND), store_did_not_answer(), Run::Done],
    );
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT), lane)
                    .with_lane(LaneId::new(ExclusiveWorker::NAME, BIG), big_lane()),
            )
            .module(|engine| {
                engine.worker(worker).planner(ExclusivePlanner::default());
            }),
    );

    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s exclusive.worker/default task:1 submitted",
            "0s exclusive.worker/default task:1 started attempt 1",
            "1s exclusive.worker/default task:1 timed out, move to big",
            "1s exclusive.worker/big task:1 started attempt 2",
            "1s exclusive.worker/big task:1 failed, retry in 10s",
            "11s exclusive.worker/big task:1 started attempt 3",
            "11s exclusive.worker/big task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_cycle_of_timeout_lanes_ends_in_a_dead_letter() {
    let lane = LaneConfig::new(nonzero(1), SECOND).on_timeout(Lane::DEFAULT);
    let worker = TestWorker::default().runs(1, (0..5).map(|_| Run::Sleep(5 * SECOND)));
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    let timeline = kit.timeline();
    let moves = timeline
        .iter()
        .filter(|line| line.ends_with("timed out, move to default"))
        .count();
    assert_eq!(moves, 4, "{timeline:#?}");
    assert_eq!(
        timeline.last().map(String::as_str),
        Some(
            "5s test.worker/default task:1 timed out, dead-letter as failed: the task ran longer than the lane timeout of 1s"
        )
    );
}

#[tokio::test(start_paused = true)]
async fn a_task_delivered_too_often_dead_letters_as_poison() {
    let not_ready = || Run::Error(TaskError::defer(Duration::from_millis(1), "not_ready"));
    let worker = TestWorker::default().runs(1, (0..1_001).map(|_| not_ready()));
    let kit = test_flow(worker);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    let timeline = kit.timeline();
    let starts = timeline
        .iter()
        .filter(|line| line.contains("started attempt"))
        .count();
    assert_eq!(starts, 1_000);
    assert!(
        timeline.last().is_some_and(|line| line.ends_with(
            "delivered too often, dead-letter as poison: the queue delivered the task 1001 times"
        )),
        "{:?}",
        timeline.last()
    );
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_failed());
}

#[tokio::test(start_paused = true)]
async fn an_endless_throttle_pauses_the_lane_for_at_most_its_max_age() {
    let lane = LaneConfig::new(nonzero(1), MINUTE).max_age(HOUR);
    let gone = TaskError::throttle(Duration::MAX, "store_gone");
    let worker = TestWorker::default().runs(1, [Run::Error(gone), Run::Done]);
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 throttled, pause the lane for 1h",
            "1h test.worker/default task:1 started attempt 1",
            "1h test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_shared_run_longer_than_the_ack_wait_runs_once() {
    let lane = LaneConfig::new(nonzero(2), HOUR);
    let worker = TestWorker::default().runs(1, [Run::Sleep(10 * MINUTE)]);
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "10m test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_task_with_no_on_timeout_lane_retries_and_uses_an_attempt() {
    let lane = LaneConfig::new(nonzero(1), SECOND);
    let worker = TestWorker::default().runs(1, [Run::Sleep(5 * SECOND)]);
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "1s test.worker/default task:1 timed out, retry in 1s",
            "2s test.worker/default task:1 started attempt 2",
            "2s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_task_older_than_its_max_age_dead_letters_as_expired() {
    let lane = LaneConfig::new(nonzero(1), MINUTE).max_age(HOUR);
    let not_ready = || Run::Error(TaskError::defer(20 * MINUTE, "not_ready"));
    let worker = TestWorker::default().runs(1, (0..4).map(|_| not_ready()));
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 deferred, redeliver in 20m",
            "20m test.worker/default task:1 started attempt 1",
            "20m test.worker/default task:1 deferred, redeliver in 20m",
            "40m test.worker/default task:1 started attempt 1",
            "40m test.worker/default task:1 deferred, redeliver in 20m",
            "1h test.worker/default task:1 started attempt 1",
            "1h test.worker/default task:1 deferred, dead-letter as expired: the task is older than its max age of 1h",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_task_deferred_for_almost_the_max_task_age_still_dead_letters() {
    let max_age = MAX_TASK_AGE - HOUR;
    let lane = LaneConfig::new(nonzero(1), MINUTE).max_age(max_age);
    let not_ready = || Run::Error(TaskError::defer(max_age - MINUTE, "not_ready"));
    let worker = TestWorker::default().runs(1, (0..5).map(|_| not_ready()));
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_failed(), "{:#?}", kit.timeline());
    let summaries = kit.find_tasks::<TestWorker>();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].error_class, Some("expired"));
}

#[tokio::test(start_paused = true)]
async fn a_deferred_task_comes_back_by_its_max_age_and_not_after() {
    let lane = LaneConfig::new(nonzero(1), MINUTE).max_age(HOUR);
    let not_ready = || Run::Error(TaskError::defer(59 * MINUTE, "not_ready"));
    let worker = TestWorker::default().runs(1, (0..3).map(|_| not_ready()));
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 deferred, redeliver in 59m",
            "59m test.worker/default task:1 started attempt 1",
            "59m test.worker/default task:1 deferred, redeliver in 1m",
            "1h test.worker/default task:1 started attempt 1",
            "1h test.worker/default task:1 deferred, dead-letter as expired: the task is older than its max age of 1h",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn the_age_of_a_task_counts_from_its_first_start_not_from_its_submit() {
    let lane = LaneConfig::new(nonzero(1), 3 * HOUR).max_age(HOUR);
    let not_ready = TaskError::defer(MINUTE, "not_ready");
    let worker = TestWorker::default()
        .runs(1, [Run::Sleep(2 * HOUR)])
        .runs(2, [Run::Error(not_ready)]);
    let kit = test_flow_with_default_lane(worker, lane);

    kit.fire::<TestPlanner>(events([1, 2])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:2 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "2h test.worker/default task:1 done",
            "2h test.worker/default task:2 started attempt 1",
            "2h test.worker/default task:2 deferred, redeliver in 1m",
            "2h1m test.worker/default task:2 started attempt 1",
            "2h1m test.worker/default task:2 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_unregistered_worker_delivery_is_redelivered_as_incompatible() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let backend = Backend {
        queue: Arc::new(RenameFirstWorker {
            queue: Arc::clone(&backend.queue),
            renamed: AtomicBool::new(false),
        }),
        ..backend
    };
    let builder = Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default());
    });
    let kit = Testkit::start_on(builder, memory, backend);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s future.worker/default task:1 incompatible, redeliver in 30s",
            "30s test.worker/default task:1 started attempt 1",
            "30s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_moved_task_keeps_its_task_id_in_the_ledger() {
    let memory = MemoryBackend::default();
    let submitted = Arc::new(Mutex::new(Vec::new()));
    let ended = Arc::new(Mutex::new(Vec::new()));
    let ledger = RecordingLedger {
        inner: memory.ledger(),
        submitted: Arc::clone(&submitted),
        ended: Arc::clone(&ended),
    };
    let lane = LaneConfig::new(nonzero(1), SECOND).on_timeout(BIG);
    let config = EngineConfig::default()
        .with_lane(LaneId::new(TestWorker::NAME, Lane::DEFAULT), lane)
        .with_lane(LaneId::new(TestWorker::NAME, BIG), big_lane());
    let worker = TestWorker::default().runs(1, [Run::Sleep(5 * SECOND), Run::Done]);
    let builder = Engine::builder()
        .config(config)
        .ledger(ledger)
        .module(|engine| {
            engine.worker(worker).planner(TestPlanner::default());
        });
    let backend = memory.backend();
    let kit = Testkit::start_on(builder, memory, backend);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    let submitted = submitted.lock().clone();
    let ended = ended.lock().clone();
    assert_eq!(submitted.len(), 1, "{submitted:?}");
    assert_eq!(
        ended, submitted,
        "the moved task ends under its submitted task id"
    );
    assert_eq!(kit.count_progress_entries(), 0);
}
