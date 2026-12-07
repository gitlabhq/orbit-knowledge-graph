mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::TaskId;
use indexing_engine_next::backend::Backend;
use indexing_engine_next::backend::{Delivery, TaskMessage, TaskQueue};
use indexing_engine_next::ledger::{JobSummary, Ledger, LedgerEntry, TaskEnd};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::testkit::{Testkit, fail_every_nth_progress_read};
use indexing_engine_next::{Engine, EngineConfig};
use indexing_engine_next::{LaneConfig, LaneId, MAX_TASK_AGE};

use support::{
    ExclusivePlanner, ExclusiveWorker, MINUTE, Run, TestPlanner, TestWorker, events, nonzero,
    task_key, tenant,
};

struct FailFirstMove {
    queue: Arc<dyn TaskQueue>,
    failed: AtomicBool,
}

struct FailFirstSubmitted {
    ledger: Arc<dyn Ledger>,
    failed: AtomicBool,
}

#[async_trait]
impl TaskQueue for FailFirstMove {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        if message.lane == Lane::BACKFILL && !self.failed.swap(true, Ordering::SeqCst) {
            return Err(anyhow!("the queue is unreachable"));
        }
        self.queue.publish(message).await
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        self.queue.pull(lane, max).await
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        self.queue.wait_for_ready(lane).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        self.queue.wait_until_closed().await
    }
}

#[async_trait]
impl Ledger for FailFirstSubmitted {
    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()> {
        if let LedgerEntry::TaskSubmitted { .. } = entry
            && !self.failed.swap(true, Ordering::SeqCst)
        {
            return Err(anyhow!("the ledger is unreachable"));
        }
        self.ledger.record(entry).await
    }

    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        self.ledger.last_job(tenant, worker, key).await
    }

    async fn task_end(&self, tenant: &Tenant, task: TaskId) -> anyhow::Result<Option<TaskEnd>> {
        self.ledger.task_end(tenant, task).await
    }
}

fn store_did_not_answer() -> Run {
    Run::Error(anyhow!("the store did not answer").into())
}

fn exclusive_flow_with_unreadable_progress(worker: ExclusiveWorker) -> Testkit {
    let memory = MemoryBackend::default();
    let backend = fail_every_nth_progress_read(memory.backend(), 1);
    let builder = Engine::builder().module(|engine| {
        engine.worker(worker).planner(ExclusivePlanner::default());
    });
    Testkit::start_on(builder, memory, backend)
}

fn fail_the_first_move(backend: Backend) -> Backend {
    Backend {
        queue: Arc::new(FailFirstMove {
            queue: backend.queue.clone(),
            failed: AtomicBool::new(false),
        }),
        ..backend
    }
}

fn fail_the_first_submit_record(ledger: Arc<dyn Ledger>) -> Arc<dyn Ledger> {
    Arc::new(FailFirstSubmitted {
        ledger,
        failed: AtomicBool::new(false),
    })
}

#[tokio::test(start_paused = true)]
async fn a_move_that_fails_to_publish_moves_on_the_next_delivery() {
    let backfill = LaneId::new(TestWorker::NAME, Lane::BACKFILL);
    let live = LaneConfig::new(nonzero(1), MINUTE).on_timeout(Lane::BACKFILL);
    let stall = || Run::Sleep(5 * MINUTE);
    let worker = TestWorker::default().runs(1, [stall(), stall(), Run::Done]);
    let config = EngineConfig::default()
        .with_lane(LaneId::new(TestWorker::NAME, Lane::DEFAULT), live)
        .with_lane(backfill, LaneConfig::new(nonzero(1), 10 * MINUTE));
    let builder = Engine::builder().config(config).module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    });
    let memory = MemoryBackend::default();
    let backend = fail_the_first_move(memory.backend());
    let kit = Testkit::start_on(builder, memory, backend);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "1m30s test.worker/default task:1 started attempt 2",
            "2m30s test.worker/default task:1 timed out, move to backfill",
            "2m30s test.worker/backfill task:1 started attempt 3",
            "2m30s test.worker/backfill task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_finished_run_with_unreadable_progress_leaves_an_entry_that_expires() {
    let worker = ExclusiveWorker::default().runs(1, [store_did_not_answer(), Run::Done]);
    let kit = exclusive_flow_with_unreadable_progress(worker);

    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;
    let left_after_the_run = kit.count_progress_entries();
    tokio::time::sleep(MAX_TASK_AGE).await;

    assert_eq!(
        kit.timeline(),
        [
            "0s exclusive.worker/default task:1 submitted",
            "0s exclusive.worker/default task:1 started attempt 1",
            "0s exclusive.worker/default task:1 failed, retry in 1s",
            "1s exclusive.worker/default task:1 started attempt 1",
            "1s exclusive.worker/default task:1 done",
        ]
    );
    assert_eq!(left_after_the_run, 1);
    assert_eq!(kit.count_progress_entries(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_failed_run_with_unreadable_progress_retries_and_its_entry_expires() {
    let fails = [store_did_not_answer(), store_did_not_answer(), Run::Done];
    let kit = exclusive_flow_with_unreadable_progress(ExclusiveWorker::default().runs(1, fails));

    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;
    tokio::time::sleep(MAX_TASK_AGE).await;

    assert_eq!(
        kit.timeline(),
        [
            "0s exclusive.worker/default task:1 submitted",
            "0s exclusive.worker/default task:1 started attempt 1",
            "0s exclusive.worker/default task:1 failed, retry in 1s",
            "1s exclusive.worker/default task:1 started attempt 1",
            "1s exclusive.worker/default task:1 failed, retry in 1s",
            "2s exclusive.worker/default task:1 started attempt 1",
            "2s exclusive.worker/default task:1 done",
        ]
    );
    assert_eq!(kit.count_progress_entries(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_submit_retried_after_a_failed_ledger_write_records_its_job() {
    let memory = MemoryBackend::default();
    let ledger = fail_the_first_submit_record(memory.ledger());
    let backend = memory.backend();
    let builder = Engine::builder().ledger(ledger).module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default());
    });
    let kit = Testkit::start_on(builder, memory, backend);

    let failed = kit.try_fire::<TestPlanner>(events([1])).await;
    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert!(failed.is_err(), "the first submit sees the ledger fail");
    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 already pending",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 done",
        ]
    );
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1));
    let job = job.expect("the ledger holds the job of the retried submit");
    assert!(job.is_done(), "{job:?}");
    assert_eq!(job.count_tasks(), 1);
}
