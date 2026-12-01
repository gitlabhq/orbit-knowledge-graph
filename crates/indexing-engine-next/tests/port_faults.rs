mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::ports::Ports;
use indexing_engine_next::prelude::*;
use indexing_engine_next::task::{Delivery, TaskMessage, TaskQueue};
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::{JobSummary, LaneConfig, LaneId, Ledger, LedgerEntry};

use support::{MINUTE, Run, TestPlanner, TestWorker, events, nonzero, task_key, tenant};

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

    async fn find_last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        self.ledger.find_last_job(tenant, worker, key).await
    }
}

fn fail_the_first_move(ports: Ports) -> Ports {
    Ports {
        queue: Arc::new(FailFirstMove {
            queue: ports.queue.clone(),
            failed: AtomicBool::new(false),
        }),
        ..ports
    }
}

fn fail_the_first_submit_record(ports: Ports) -> Ports {
    Ports {
        ledger: Arc::new(FailFirstSubmitted {
            ledger: ports.ledger.clone(),
            failed: AtomicBool::new(false),
        }),
        ..ports
    }
}

#[tokio::test(start_paused = true)]
async fn a_move_that_fails_to_publish_moves_on_the_next_delivery() {
    let backfill = LaneId::new(TestWorker::NAME, Lane::BACKFILL);
    let live = LaneConfig::new(nonzero(1), MINUTE).on_timeout(backfill);
    let stall = || Run::Sleep(5 * MINUTE);
    let worker = TestWorker::default().runs(1, [stall(), stall(), Run::Done]);
    let kit = Testkit::new()
        .lane::<TestWorker>(Lane::DEFAULT, live)
        .lane::<TestWorker>(Lane::BACKFILL, LaneConfig::new(nonzero(1), 10 * MINUTE))
        .wrap_ports(fail_the_first_move)
        .module(|engine| {
            engine.worker(worker).planner(TestPlanner::default());
        });

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "1m30s test.worker/default task:1 started attempt 1",
            "2m30s test.worker/default task:1 timed out, move to backfill",
            "2m30s test.worker/backfill task:1 started attempt 2",
            "2m30s test.worker/backfill task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_submit_retried_after_a_failed_ledger_write_records_its_job() {
    let kit = Testkit::new()
        .wrap_ports(fail_the_first_submit_record)
        .module(|engine| {
            engine
                .worker(TestWorker::default())
                .planner(TestPlanner::default());
        });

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
