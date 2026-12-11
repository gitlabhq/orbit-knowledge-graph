use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::backend::{Backend, DeadLetter, DeadLetterQueue};
use indexing_engine_next::ledger::{Ledger, LedgerEntry, TaskResult};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::testkit::{
    InterceptLedger, InterceptQueue, Testkit, fail_every_nth_progress_read,
};
use indexing_engine_next::{Engine, EngineConfig};
use indexing_engine_next::{LaneConfig, LaneId, MAX_TASK_AGE};
use orbit_observability::indexer::engine_next as metric;

use crate::support::{
    ExclusivePlanner, ExclusiveWorker, MINUTE, MetricHarness, Run, TestPlanner, TestWorker, events,
    nonzero, task_key, tenant,
};

struct FailFirstDeadLetter {
    dead_letters: Arc<dyn DeadLetterQueue>,
    failed: AtomicBool,
}

#[async_trait]
impl DeadLetterQueue for FailFirstDeadLetter {
    async fn publish(&self, letter: DeadLetter) -> anyhow::Result<()> {
        if !self.failed.swap(true, Ordering::SeqCst) {
            return Err(anyhow!("the dead-letter stream is unreachable"));
        }
        self.dead_letters.publish(letter).await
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
    let failed = Arc::new(AtomicBool::new(false));
    let queue =
        InterceptQueue::new(Arc::clone(&backend.queue)).on_publish(move |message, inner| {
            let failed = Arc::clone(&failed);
            async move {
                if message.lane == Lane::BACKFILL && !failed.swap(true, Ordering::SeqCst) {
                    return Err(anyhow!("the queue is unreachable"));
                }
                inner.publish(message).await
            }
        });
    backend.with_queue(Arc::new(queue))
}

fn fail_the_first_submit_record(ledger: Arc<dyn Ledger>) -> Arc<dyn Ledger> {
    let failed = Arc::new(AtomicBool::new(false));
    Arc::new(InterceptLedger::on_record(ledger, move |entry, inner| {
        let failed = Arc::clone(&failed);
        async move {
            if let LedgerEntry::TaskSubmitted { .. } = entry
                && !failed.swap(true, Ordering::SeqCst)
            {
                return Err(anyhow!("the ledger is unreachable"));
            }
            inner.record(entry).await
        }
    }))
}

fn fail_the_first_end_record(ledger: Arc<dyn Ledger>) -> Arc<dyn Ledger> {
    let failed = Arc::new(AtomicBool::new(false));
    Arc::new(InterceptLedger::on_record(ledger, move |entry, inner| {
        let failed = Arc::clone(&failed);
        async move {
            if let LedgerEntry::TaskEnded(_) = entry
                && !failed.swap(true, Ordering::SeqCst)
            {
                return Err(anyhow!("the ledger is unreachable"));
            }
            inner.record(entry).await
        }
    }))
}

fn fail_the_first_dead_letter(backend: Backend) -> Backend {
    let dead_letters = Arc::new(FailFirstDeadLetter {
        dead_letters: Arc::clone(&backend.dead_letters),
        failed: AtomicBool::new(false),
    });
    backend.with_dead_letters(dead_letters)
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

#[tokio::test(start_paused = true)]
async fn a_failed_dead_letter_publish_redelivers_and_publishes_on_the_next_delivery() {
    let permanent = || Run::Error(TaskError::permanent(anyhow!("bad input")));
    let worker = TestWorker::default().runs(1, [permanent()]);
    let builder = Engine::builder().module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    });
    let memory = MemoryBackend::default();
    let backend = fail_the_first_dead_letter(memory.backend());
    let kit = Testkit::start_on(builder, memory, backend);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "30s test.worker/default task:1 permanent, dead-letter as permanent: bad input",
        ]
    );
    let letters = kit.find_dead_letters::<TestWorker>();
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].class, "permanent");
    assert_eq!(letters[0].reason, "bad input");
    assert_eq!(kit.count_progress_entries(), 0);
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_failed(), "{job:?}");
}

#[tokio::test(start_paused = true)]
async fn a_ledger_failure_after_dead_letter_publish_deduplicates_the_dead_letter() {
    let permanent = || Run::Error(TaskError::permanent(anyhow!("bad input")));
    let worker = TestWorker::default().runs(1, [permanent()]);
    let memory = MemoryBackend::default();
    let ledger = fail_the_first_end_record(memory.ledger());
    let backend = memory.backend();
    let builder = Engine::builder().ledger(ledger).module(|engine| {
        engine.worker(worker).planner(TestPlanner::default());
    });
    let kit = Testkit::start_on(builder, memory, backend);

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    let letters = kit.find_dead_letters::<TestWorker>();
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].reason, "bad input");
    assert_eq!(kit.count_progress_entries(), 0);
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_failed(), "{job:?}");
}

struct CountingPermanentFailWorker {
    runs: Arc<AtomicUsize>,
}

#[async_trait]
impl Worker for CountingPermanentFailWorker {
    const NAME: &'static str = "counting.permanent";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        task_key(*input)
    }

    async fn run(&self, _ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        Err(TaskError::permanent(anyhow!("bad input")))
    }
}

struct CountingAlwaysFailDeadLetter {
    attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl DeadLetterQueue for CountingAlwaysFailDeadLetter {
    async fn publish(&self, _letter: DeadLetter) -> anyhow::Result<()> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err(anyhow!("the dead letter exceeds the broker payload limit"))
    }
}

#[tokio::test(start_paused = true)]
async fn a_permanently_failing_dead_letter_publish_does_not_rerun_the_worker_and_keeps_the_real_class()
 {
    let memory = MemoryBackend::default();
    let worker_runs = Arc::new(AtomicUsize::new(0));
    let publish_attempts = Arc::new(AtomicUsize::new(0));
    let recorded_result = Arc::new(parking_lot::Mutex::new(None));
    let ledger = InterceptLedger::on_record(memory.ledger(), {
        let recorded_result = Arc::clone(&recorded_result);
        move |entry, inner| {
            let recorded_result = Arc::clone(&recorded_result);
            async move {
                if let LedgerEntry::TaskEnded(end) = &entry {
                    *recorded_result.lock() = Some(end.result.clone());
                }
                inner.record(entry).await
            }
        }
    });
    let backend = memory
        .backend()
        .with_dead_letters(Arc::new(CountingAlwaysFailDeadLetter {
            attempts: Arc::clone(&publish_attempts),
        }));
    let metrics = MetricHarness::new();
    let builder = Engine::builder()
        .meter(&metrics.meter)
        .ledger(ledger)
        .module(|engine| {
            engine
                .worker(CountingPermanentFailWorker {
                    runs: Arc::clone(&worker_runs),
                })
                .planner(crate::support::TaskPlanner::<CountingPermanentFailWorker>::default());
        });
    let kit = Testkit::start_on(builder, memory, backend);

    kit.fire::<crate::support::TaskPlanner<CountingPermanentFailWorker>>(events([1]))
        .await;
    let settled = tokio::time::timeout(10 * MINUTE, kit.run_until_idle()).await;
    metrics.flush();

    assert!(
        settled.is_ok(),
        "a permanently failing dead-letter publish must settle within its retry budget"
    );
    assert_eq!(
        worker_runs.load(Ordering::SeqCst),
        1,
        "publish retries must not re-run the worker"
    );
    assert_eq!(publish_attempts.load(Ordering::SeqCst), 5);
    assert_eq!(kit.count_progress_entries(), 0);
    assert_eq!(
        *recorded_result.lock(),
        Some(TaskResult::DeadLetter {
            class: "permanent",
            reason: "bad input".to_owned(),
        })
    );
    let given_up = metrics.counter(
        metric::TASK_ERRORS.otel_name,
        &[
            ("worker", CountingPermanentFailWorker::NAME),
            ("lane", "default"),
            ("step", "port_call_failed"),
            ("error_kind", "dead_letter_publish_failed"),
        ],
    );
    assert_eq!(given_up, 1);
}

struct AlwaysFailDeadLetter;

#[async_trait]
impl DeadLetterQueue for AlwaysFailDeadLetter {
    async fn publish(&self, _letter: DeadLetter) -> anyhow::Result<()> {
        Err(anyhow!("the dead letter exceeds the broker payload limit"))
    }
}

#[tokio::test(start_paused = true)]
async fn a_poison_delivery_still_acks_and_records_the_ledger_when_dead_letter_publish_fails() {
    let memory = MemoryBackend::default();
    let base = memory.backend();
    let delivered = Arc::new(AtomicUsize::new(0));
    let queue = InterceptQueue::new(Arc::clone(&base.queue)).on_pull({
        let delivered = Arc::clone(&delivered);
        move |lane, max, inner| {
            let delivered = Arc::clone(&delivered);
            async move {
                let mut batch = inner.pull(&lane, max).await?;
                if batch.is_empty() {
                    return Ok(batch);
                }
                delivered.fetch_add(1, Ordering::SeqCst);
                for item in &mut batch {
                    item.delivery_count = 1_001;
                }
                Ok(batch)
            }
        }
    });
    let backend = base
        .with_queue(Arc::new(queue))
        .with_dead_letters(Arc::new(AlwaysFailDeadLetter));
    let metrics = MetricHarness::new();
    let builder = Engine::builder().meter(&metrics.meter).module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default());
    });
    let kit = Testkit::start_on(builder, memory, backend);

    kit.fire::<TestPlanner>(events([1])).await;
    let settled = tokio::time::timeout(MINUTE, kit.run_until_idle()).await;
    metrics.flush();

    assert!(
        settled.is_ok(),
        "a poison delivery must settle instead of looping when dead-letter publish fails"
    );

    assert_eq!(
        delivered.load(Ordering::SeqCst),
        1,
        "a poison delivery must ack instead of redelivering forever when dead-letter publish fails"
    );
    let job = kit
        .last_job::<TestWorker>(&tenant(), &task_key(1))
        .expect("the ledger records the poison task");
    assert!(job.is_failed(), "{job:?}");
    let publish_errors = metrics.counter(
        metric::TASK_ERRORS.otel_name,
        &[
            ("worker", TestWorker::NAME),
            ("lane", "default"),
            ("step", "port_call_failed"),
            ("error_kind", "dead_letter_publish_failed"),
        ],
    );
    assert_eq!(publish_errors, 1);
}
