use std::collections::BTreeMap;
use std::fmt::Display;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::bail;
use futures::FutureExt;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tracing::Instrument;

use super::Runner;
use super::leases::Acquisition;
use crate::api::config::LaneConfig;
use crate::api::lane::Lane;
use crate::api::trigger::StreamEvent;
use crate::api::worker::{Completion, EncodedOutcome, Permit, PoolAccess, TaskError};
use crate::api::{Failure, Fence};
use crate::engine::schedule::elapsed_since;
use crate::engine::submit::clear_if_still_pending;
use crate::engine::{ErasedWorker, describe_panic};
use crate::ports::clock::Clock;
use crate::ports::dead_letter::DeadLetter;
use crate::ports::ledger::{LedgerEntry, TaskEnd, TaskResult};
use crate::ports::queue::{Delivery, PendingDeadLetter, TaskMessage, TaskProgress};
use crate::ports::store::{Revision, Versioned, WriteOutcome};
use crate::protocol::lease::Hold;
use crate::protocol::retry::{Attempt, FailedRun, NextStep};

const MAX_DELIVERIES: u64 = 1_000;
const MAX_DEAD_LETTER_PUBLISH_ATTEMPTS: u16 = 5;
const MAX_REASON_BYTES: usize = 4_096;
const TRUNCATED_SUFFIX: &str = "...";

struct RunProgress {
    started_at: SystemTime,
    stored: Versioned<TaskProgress>,
    progress: TaskProgress,
}

impl Runner {
    pub(super) async fn run_delivered_task(
        self: Arc<Self>,
        delivery: Delivery,
        lane: Arc<LaneConfig>,
        slot: Permit,
    ) {
        let worker = match self.accept_delivery(&delivery) {
            Ok(worker) => worker,
            Err(refused) => return self.refuse_delivery(&delivery, refused, &lane).await,
        };
        self.run_task(worker.as_ref(), delivery, &lane, slot).await;
    }

    fn accept_delivery(&self, delivery: &Delivery) -> Result<Arc<dyn ErasedWorker>, FailedRun> {
        if delivery.delivery_count > MAX_DELIVERIES {
            return Err(FailedRun::DeliveredTooOften {
                delivery_count: delivery.delivery_count,
            });
        }

        match self.engine.registry.find_worker(&delivery.message.worker) {
            Some(worker) => Ok(Arc::clone(worker)),
            None => Err(FailedRun::Error(TaskError::incompatible(
                "worker_not_registered",
            ))),
        }
    }

    async fn refuse_delivery(&self, delivery: &Delivery, refused: FailedRun, lane: &LaneConfig) {
        let message = &delivery.message;
        let now = self.engine.backend.clock.now().await;
        let pending = self.engine.backend.pending();

        if let Err(error) = clear_if_still_pending(&pending, message).await {
            self.report_port_error(message, "pending_clear_failed", error);
        }

        let run = self.load_run_progress(delivery, now).await;
        self.fail_task(delivery, None, &run, refused, Duration::ZERO, lane)
            .await;
    }

    async fn run_task(
        &self,
        worker: &dyn ErasedWorker,
        delivery: Delivery,
        lane: &LaneConfig,
        slot: Permit,
    ) {
        let message = &delivery.message;
        let in_flight = delivery.in_flight.as_ref();
        let mut hold = if worker.needs_lease() {
            match self.leases.acquire_or_give_back(message, in_flight).await {
                Ok(Acquisition::Held(hold)) => Some(hold),
                Ok(Acquisition::GivenBack) => return,
                Err(error) => return self.abandon_run(message, "lease_failed", error).await,
            }
        } else {
            None
        };
        let run = match self.start_task(&delivery).await {
            Ok(run) => run,
            Err(error) => return self.abandon_run(message, "start_failed", error).await,
        };
        if let Some(pending) = run.progress.dead_letter.clone() {
            self.settle_dead_letter(&delivery, hold.as_ref(), &run, pending, Duration::ZERO)
                .await;
            drop(slot);
            return;
        }

        let fence = hold.as_ref().map_or_else(Fence::default, Hold::fence);
        let permit_lost = Arc::new(Notify::new());
        let pools = self.pools.for_task(Arc::clone(&permit_lost));
        let shared_slot = Arc::new(Mutex::new(Some(slot)));
        let clock = self.engine.backend.clock.as_ref();
        let attempt_started = clock.now().await;
        let span = open_task_span(message, run.progress.attempts_used + 1);
        let defer_after = self.engine.backend.lease_rules.renew_every;
        let attempt = tokio::select! {
            biased;
            () = self.heartbeat(&mut hold, &delivery, run.started_at) => return,
            () = permit_lost.notified() => Attempt::Failed(FailedRun::Error(TaskError::defer(
                defer_after,
                "pool_lease_lost",
            ))),
            attempt = run_attempt(
                clock,
                worker,
                pools,
                Arc::clone(&shared_slot),
                fence,
                &message.input,
                lane.timeout,
            )
                .instrument(span) => attempt,
        };
        let duration = elapsed_since(attempt_started, clock.now().await);

        self.settle(&delivery, hold.as_ref(), &run, attempt, duration, lane)
            .await;
        drop(shared_slot);
    }

    async fn heartbeat(
        &self,
        hold: &mut Option<Hold>,
        delivery: &Delivery,
        started_at: SystemTime,
    ) {
        if let Some(hold) = hold {
            self.leases
                .renew_while_running(
                    hold,
                    &delivery.message,
                    delivery.in_flight.as_ref(),
                    started_at,
                )
                .await;
            return;
        }
        let every = self.engine.backend.lease_rules.renew_every;
        loop {
            self.engine.backend.clock.sleep(every).await;
            if let Err(error) = delivery.in_flight.ack_progress().await {
                self.report_port_error(&delivery.message, "ack_progress_failed", error);
            }
        }
    }

    async fn start_task(&self, delivery: &Delivery) -> anyhow::Result<RunProgress> {
        let message = &delivery.message;
        let now = self.engine.backend.clock.now().await;
        let run = self.load_run_progress(delivery, now).await;
        let pending = self.engine.backend.pending();
        let _ = clear_if_still_pending(&pending, message).await?;

        if run.progress.dead_letter.is_none() {
            self.engine.telemetry.record_task_started(
                message,
                message.waited_until(now),
                run.progress.attempts_used + 1,
            );
        }
        Ok(run)
    }

    async fn load_run_progress(&self, delivery: &Delivery, started_at: SystemTime) -> RunProgress {
        let stored = self.read_stored_progress(delivery).await;
        let progress = stored
            .value
            .clone()
            .unwrap_or_else(|| TaskProgress::first_run(started_at));
        RunProgress {
            started_at,
            stored,
            progress,
        }
    }

    async fn settle(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        run: &RunProgress,
        attempt: Attempt,
        duration: Duration,
        lane: &LaneConfig,
    ) {
        match attempt {
            Attempt::Finished(outcome) => {
                self.finish_task(delivery, hold, run, outcome, duration)
                    .await;
            }
            Attempt::Failed(failed) => {
                self.fail_task(delivery, hold, run, failed, duration, lane)
                    .await;
            }
        }
    }

    async fn finish_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        run: &RunProgress,
        outcome: EncodedOutcome,
        duration: Duration,
    ) {
        let message = &delivery.message;
        for child in outcome.children {
            let submitted = self.engine.submit_task(
                message.job,
                message.tenant.clone(),
                child,
                message.lane.clone(),
            );
            if let Err(error) = submitted.await {
                return self
                    .abandon_run(message, "child_submit_failed", error)
                    .await;
            }
        }

        let result = match outcome.completion {
            Completion::Done(output) => {
                if self.engine.registry.has_done_listener(&message.worker) {
                    let done = StreamEvent::done(&message.worker, output, message.lane.clone());
                    if let Err(error) = self.engine.backend.events.publish(done).await {
                        return self
                            .abandon_run(message, "done_publish_failed", error)
                            .await;
                    }
                }
                TaskResult::Done
            }
            Completion::NoChange => TaskResult::NoChange,
        };
        let changed = result == TaskResult::Done;
        let rows: u64 = outcome.rows.values().sum();
        if let Err(error) = self.record_end(message, run, result, outcome.rows).await {
            return self
                .abandon_run(message, "ledger_write_failed", error)
                .await;
        }
        self.close_task(delivery, hold, &run.stored).await;
        self.engine
            .telemetry
            .record_task_finished(message, changed, duration, rows);
    }

    async fn fail_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        run: &RunProgress,
        failed: FailedRun,
        duration: Duration,
        lane: &LaneConfig,
    ) {
        let message = &delivery.message;
        let failure = failed.build_failure();
        let stored = &run.stored;
        let progress = &run.progress;

        let now = self.engine.backend.clock.now().await;
        let next = NextStep::decide(failed, progress.attempts_used, progress.age_at(now), lane);
        match &next {
            NextStep::Retry { after } => {
                self.redeliver(delivery, hold, stored, progress.use_attempt(), *after)
                    .await;
            }
            NextStep::Redeliver { after } => {
                self.redeliver(delivery, hold, stored, progress.clone(), *after)
                    .await;
            }
            NextStep::PauseLane { after } => {
                self.pause_lane(message, now + *after);
                self.redeliver(delivery, hold, stored, progress.clone(), *after)
                    .await;
            }
            NextStep::MoveLane { to } => {
                let moved = self
                    .move_task(delivery, hold, stored, progress.use_attempt(), to)
                    .await;
                if let Err(error) = moved {
                    return self.abandon_run(message, "move_failed", error).await;
                }
            }
            NextStep::DeadLetter { class, reason } => {
                let pending = PendingDeadLetter {
                    class: (*class).to_owned(),
                    reason: reason.clone(),
                    failure_kind: failure.kind.to_owned(),
                    publish_attempts: 0,
                };
                self.settle_dead_letter(delivery, hold, run, pending, duration)
                    .await;
                return;
            }
        }

        self.engine
            .telemetry
            .record_task_failed(message, &failure, &next, duration);
    }

    async fn settle_dead_letter(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        run: &RunProgress,
        pending: PendingDeadLetter,
        duration: Duration,
    ) {
        let message = &delivery.message;
        let class = resolve_dead_letter_class(&pending.class);
        let failure_kind = resolve_failure_kind(&pending.failure_kind);
        let now = self.engine.backend.clock.now().await;
        let letter = DeadLetter::from_task(
            message,
            run.progress.attempts_used + 1,
            class,
            truncate_reason(pending.reason.clone()),
            now,
        );
        if let Err(error) = self.engine.backend.dead_letters.publish(letter).await {
            let attempts = pending.publish_attempts.saturating_add(1);
            if attempts < MAX_DEAD_LETTER_PUBLISH_ATTEMPTS
                && delivery.delivery_count <= MAX_DELIVERIES
            {
                let next_pending = PendingDeadLetter {
                    publish_attempts: attempts,
                    ..pending
                };
                let updated = run.progress.with_dead_letter(next_pending);
                self.record_progress(message, run.stored.revision, updated)
                    .await;
                self.release_lease(message, hold).await;
                self.abandon_run(message, "dead_letter_publish_failed", error)
                    .await;
                return;
            }
            self.report_port_error(message, "dead_letter_publish_failed", error);
        }

        let result = TaskResult::DeadLetter {
            class,
            reason: pending.reason.clone(),
        };
        if let Err(error) = self.record_end(message, run, result, BTreeMap::new()).await {
            if run.progress.dead_letter.as_ref() != Some(&pending) {
                let updated = run.progress.with_dead_letter(pending);
                self.record_progress(message, run.stored.revision, updated)
                    .await;
            }
            self.release_lease(message, hold).await;
            return self
                .abandon_run(message, "ledger_write_failed", error)
                .await;
        }

        self.close_task(delivery, hold, &run.stored).await;
        let failure = Failure::new(failure_kind, &pending.reason);
        let next = NextStep::DeadLetter {
            class,
            reason: pending.reason,
        };
        self.engine
            .telemetry
            .record_task_failed(message, &failure, &next, duration);
    }

    async fn redeliver(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        stored: &Versioned<TaskProgress>,
        progress: TaskProgress,
        after: Duration,
    ) {
        let message = &delivery.message;

        if stored.value.as_ref() != Some(&progress) {
            self.record_progress(message, stored.revision, progress)
                .await;
        }
        self.release_lease(message, hold).await;

        if let Err(error) = delivery.in_flight.nack(after).await {
            self.report_port_error(message, "nack_failed", error);
        }
    }

    async fn move_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        stored: &Versioned<TaskProgress>,
        progress: TaskProgress,
        to: &Lane,
    ) -> anyhow::Result<()> {
        let message = &delivery.message;

        let written = self
            .engine
            .backend
            .progress()
            .write(&message.task, stored.revision, &progress)
            .await?;
        if let WriteOutcome::Conflict = written {
            bail!("another delivery of the task changed its progress");
        }

        let moved = message.move_to(to.clone());
        self.engine.backend.queue.publish(moved).await?;

        if let Err(error) = delivery.in_flight.ack().await {
            self.report_port_error(message, "ack_failed", error);
        }
        self.release_lease(message, hold).await;
        Ok(())
    }

    async fn close_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        stored: &Versioned<TaskProgress>,
    ) {
        let message = &delivery.message;

        if stored.value.is_some()
            && let Err(error) = self
                .engine
                .backend
                .progress()
                .delete(&message.task, stored.revision)
                .await
        {
            self.report_port_error(message, "progress_delete_failed", error);
        }

        if let Err(error) = delivery.in_flight.ack().await {
            self.report_port_error(message, "ack_failed", error);
        }

        self.release_lease(message, hold).await;
    }

    async fn record_end(
        &self,
        message: &TaskMessage,
        run: &RunProgress,
        result: TaskResult,
        rows: BTreeMap<&'static str, u64>,
    ) -> anyhow::Result<()> {
        let end = TaskEnd {
            job: message.job,
            task: message.task,
            worker: message.worker.clone(),
            key: message.key.clone(),
            lane: message.lane.clone(),
            attempts: run.progress.attempts_used + 1,
            rows,
            result,
        };
        self.engine.ledger.record(LedgerEntry::TaskEnded(end)).await
    }

    async fn record_progress(
        &self,
        message: &TaskMessage,
        expected: Revision,
        progress: TaskProgress,
    ) {
        let written = self
            .engine
            .backend
            .progress()
            .write(&message.task, expected, &progress)
            .await;
        match written {
            Ok(WriteOutcome::Written(_)) => {}
            Ok(WriteOutcome::Conflict) => self.report_port_error(
                message,
                "progress_conflict",
                "another delivery of the task changed its progress",
            ),
            Err(error) => self.report_port_error(message, "progress_write_failed", error),
        }
    }

    async fn release_lease(&self, message: &TaskMessage, hold: Option<&Hold>) {
        let Some(hold) = hold else {
            return;
        };
        if let Err(error) = self.leases.release(hold, &message.worker_key()).await {
            self.report_port_error(message, "lease_release_failed", error);
        }
    }

    async fn read_stored_progress(&self, delivery: &Delivery) -> Versioned<TaskProgress> {
        if !delivery.is_redelivery() && delivery.message.moves == 0 {
            return Versioned::absent();
        }

        let message = &delivery.message;
        match self.engine.backend.progress().read(&message.task).await {
            Ok(stored) => stored,
            Err(error) => {
                self.report_port_error(message, "progress_read_failed", error);
                Versioned::absent()
            }
        }
    }

    async fn abandon_run(&self, message: &TaskMessage, kind: &'static str, error: impl Display) {
        let failure = Failure::new(kind, error);
        self.engine
            .telemetry
            .record_task_error(message, "abandoned", &failure, true);
    }

    fn report_port_error(&self, message: &TaskMessage, kind: &'static str, error: impl Display) {
        let failure = Failure::new(kind, error);
        self.engine
            .telemetry
            .record_task_error(message, "port_call_failed", &failure, false);
    }
}

fn open_task_span(message: &TaskMessage, attempt: u16) -> tracing::Span {
    let task_id = message.task.as_uuid().to_string();
    let job_id = message.job.as_uuid().to_string();
    orbit_log_fields::info_span!(
        "engine.task",
        safe(TASK) = message.worker.as_str(),
        safe(LANE) = message.lane.as_str(),
        safe(TASK_ID) = task_id.as_str(),
        safe(JOB_ID) = job_id.as_str(),
        safe(ATTEMPT) = attempt,
    )
}

async fn run_attempt(
    clock: &dyn Clock,
    worker: &dyn ErasedWorker,
    pools: Arc<dyn PoolAccess>,
    slot: Arc<Mutex<Option<Permit>>>,
    fence: Fence,
    input: &[u8],
    timeout: Duration,
) -> Attempt {
    tokio::select! {
        biased;
        ran = AssertUnwindSafe(worker.run(pools, slot, fence, input)).catch_unwind() => match ran {
            Ok(Ok(outcome)) => Attempt::Finished(outcome),
            Ok(Err(error)) => Attempt::Failed(FailedRun::Error(error)),
            Err(payload) => Attempt::Failed(FailedRun::Panicked {
                message: describe_panic(payload),
            }),
        },
        () = clock.sleep(timeout) => Attempt::Failed(FailedRun::TimedOut),
    }
}

fn truncate_reason(mut reason: String) -> String {
    if reason.len() <= MAX_REASON_BYTES {
        return reason;
    }
    let cutoff = reason.floor_char_boundary(MAX_REASON_BYTES - TRUNCATED_SUFFIX.len());
    reason.truncate(cutoff);
    reason.push_str(TRUNCATED_SUFFIX);
    reason
}

fn resolve_dead_letter_class(class: &str) -> &'static str {
    match class {
        "expired" => "expired",
        "poison" => "poison",
        "panicked" => "panicked",
        "permanent" => "permanent",
        _ => "failed",
    }
}

fn resolve_failure_kind(kind: &str) -> &'static str {
    match kind {
        "permanent" => "permanent",
        "timed_out" => "timed_out",
        "delivered_too_often" => "delivered_too_often",
        "worker_panicked" => "worker_panicked",
        "deferred" => "deferred",
        "throttled" => "throttled",
        "incompatible" => "incompatible",
        _ => "failed",
    }
}
