use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt::Display;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::bail;
use futures::FutureExt;
use tokio::sync::Notify;
use tracing::Instrument;

use super::Runner;
use super::leases::Acquisition;
use crate::api::Failure;
use crate::api::config::LaneConfig;
use crate::api::lane::Lane;
use crate::api::trigger::StreamEvent;
use crate::api::worker::{
    Access, Completion, EncodedOutcome, Exclusive, Permit, Shared, TaskContext, TaskError,
};
use crate::engine::describe_panic;
use crate::engine::schedule::elapsed_since;
use crate::engine::submit::clear_if_still_pending;
use crate::engine::{ErasedWorker, RegisteredWorker};
use crate::ports::clock::Clock;
use crate::ports::ledger::{LedgerEntry, TaskEnd, TaskResult};
use crate::ports::observer::{EngineEvent, TaskStep};
use crate::ports::queue::{Delivery, TaskMessage, TaskProgress};
use crate::ports::store::{Revision, Versioned, WriteOutcome};
use crate::protocol::lease::Hold;
use crate::protocol::retry::{Attempt, FailedRun, NextStep};

const MAX_DELIVERIES: u64 = 1_000;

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

        match worker {
            RegisteredWorker::Exclusive(worker) => {
                self.run_with_lease(worker.as_ref(), delivery, &lane, slot)
                    .await;
            }
            RegisteredWorker::Shared(worker) => {
                self.run_without_lease(worker.as_ref(), delivery, &lane, slot)
                    .await;
            }
        }
    }

    fn accept_delivery(&self, delivery: &Delivery) -> Result<RegisteredWorker, FailedRun> {
        if delivery.delivery_count > MAX_DELIVERIES {
            return Err(FailedRun::DeliveredTooOften {
                delivery_count: delivery.delivery_count,
            });
        }

        match self.engine.registry.find_worker(&delivery.message.worker) {
            Some(worker) => Ok(worker.clone()),
            None => Err(FailedRun::Error(TaskError::incompatible(
                "worker_not_registered",
            ))),
        }
    }

    async fn refuse_delivery(&self, delivery: &Delivery, refused: FailedRun, lane: &LaneConfig) {
        let message = &delivery.message;
        let now = self.engine.backend.clock.now().await;

        if let Err(error) =
            clear_if_still_pending(self.engine.backend.pending.as_ref(), message).await
        {
            let failure = Failure::new("pending_clear_failed", error);
            self.observe_port_call_failure(message, now, failure);
        }

        let run = self.load_run_progress(delivery, now).await;
        self.fail_task(delivery, None, &run, refused, Duration::ZERO, lane)
            .await;
    }

    async fn run_with_lease(
        &self,
        worker: &dyn ErasedWorker<Exclusive>,
        delivery: Delivery,
        lane: &LaneConfig,
        slot: Permit,
    ) {
        let message = &delivery.message;
        let in_flight = delivery.in_flight.as_ref();

        let acquired = self.leases.acquire_or_give_back(message, in_flight).await;
        let mut hold = match acquired {
            Ok(Acquisition::Held(hold)) => hold,
            Ok(Acquisition::GivenBack) => return,
            Err(error) => return self.abandon_run(message, "lease_failed", error).await,
        };
        let run = match self.start_task(&delivery).await {
            Ok(run) => run,
            Err(error) => return self.abandon_run(message, "start_failed", error).await,
        };

        let access = Exclusive::new(hold.fence());
        let permit_lost = Arc::new(Notify::new());
        let ctx = TaskContext::new(self.pools.for_task(Arc::clone(&permit_lost)), access, slot);
        let started_at = run.started_at;
        let clock = self.engine.backend.clock.as_ref();
        let attempt_started = clock.now().await;
        let span = open_task_span(message, run.progress.attempts_used + 1);
        let defer_after = self.engine.backend.lease_rules.renew_every;
        let attempt = tokio::select! {
            biased;
            () = self.leases.renew_while_running(&mut hold, message, in_flight, started_at) => return,
            () = permit_lost.notified() => Attempt::Failed(FailedRun::Error(TaskError::defer(
                defer_after,
                "pool_lease_lost",
            ))),
            attempt = run_attempt(clock, worker, &ctx, &message.input, lane.timeout).instrument(span) => attempt,
        };
        let duration = elapsed_since(attempt_started, clock.now().await);

        self.settle(&delivery, Some(&hold), &run, attempt, duration, lane)
            .await;
    }

    async fn run_without_lease(
        &self,
        worker: &dyn ErasedWorker<Shared>,
        delivery: Delivery,
        lane: &LaneConfig,
        slot: Permit,
    ) {
        let message = &delivery.message;
        let run = match self.start_task(&delivery).await {
            Ok(run) => run,
            Err(error) => return self.abandon_run(message, "start_failed", error).await,
        };

        let permit_lost = Arc::new(Notify::new());
        let ctx = TaskContext::new(self.pools.for_task(Arc::clone(&permit_lost)), Shared, slot);
        let clock = self.engine.backend.clock.as_ref();
        let attempt_started = clock.now().await;
        let span = open_task_span(message, run.progress.attempts_used + 1);
        let defer_after = self.engine.backend.lease_rules.renew_every;
        let attempt = tokio::select! {
            biased;
            never = self.keep_in_flight(&delivery) => match never {},
            () = permit_lost.notified() => Attempt::Failed(FailedRun::Error(TaskError::defer(
                defer_after,
                "pool_lease_lost",
            ))),
            attempt = run_attempt(clock, worker, &ctx, &message.input, lane.timeout).instrument(span) => attempt,
        };
        let duration = elapsed_since(attempt_started, clock.now().await);

        self.settle(&delivery, None, &run, attempt, duration, lane)
            .await;
    }

    async fn keep_in_flight(&self, delivery: &Delivery) -> Infallible {
        let every = self.engine.backend.lease_rules.renew_every;
        loop {
            self.engine.backend.clock.sleep(every).await;
            if let Err(error) = delivery.in_flight.ack_progress().await {
                let now = self.engine.backend.clock.now().await;
                let failure = Failure::new("ack_progress_failed", error);
                self.observe_port_call_failure(&delivery.message, now, failure);
            }
        }
    }

    async fn start_task(&self, delivery: &Delivery) -> anyhow::Result<RunProgress> {
        let message = &delivery.message;
        let now = self.engine.backend.clock.now().await;
        let run = self.load_run_progress(delivery, now).await;
        let cleared_pending =
            clear_if_still_pending(self.engine.backend.pending.as_ref(), message).await?;

        let started = TaskStep::Started {
            cleared_pending,
            waited: message.waited_until(now),
            attempt: run.progress.attempts_used + 1,
        };
        self.engine
            .observer
            .observe(&EngineEvent::of_task(message, now, started));
        Ok(run)
    }

    async fn load_run_progress(&self, delivery: &Delivery, started_at: SystemTime) -> RunProgress {
        let stored = self.read_stored_progress(delivery).await;
        let progress = stored
            .value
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
        let now = self.engine.backend.clock.now().await;
        let released_lease = self.close_task(delivery, hold, &run.stored, now).await;

        let finished = TaskStep::Finished {
            released_lease,
            changed,
            duration,
            rows,
        };
        self.engine
            .observer
            .observe(&EngineEvent::of_task(message, now, finished));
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
        let progress = run.progress;

        let now = self.engine.backend.clock.now().await;
        let next = NextStep::decide(failed, progress.attempts_used, progress.age_at(now), lane);
        match &next {
            NextStep::Retry { after } => {
                self.redeliver(delivery, hold, stored, progress.use_attempt(), *after)
                    .await;
            }
            NextStep::Redeliver { after } => {
                self.redeliver(delivery, hold, stored, progress, *after)
                    .await;
            }
            NextStep::PauseLane { after } => {
                self.pause_lane(message, now + *after);
                self.redeliver(delivery, hold, stored, progress, *after)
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
                let result = TaskResult::DeadLetter {
                    class,
                    reason: reason.clone(),
                };
                if let Err(error) = self.record_end(message, run, result, BTreeMap::new()).await {
                    return self
                        .abandon_run(message, "ledger_write_failed", error)
                        .await;
                }
                self.close_task(delivery, hold, stored, now).await;
            }
        }

        let failed = TaskStep::Failed {
            failure,
            next,
            duration,
        };
        self.engine
            .observer
            .observe(&EngineEvent::of_task(message, now, failed));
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
        let now = self.engine.backend.clock.now().await;

        if stored.value != Some(progress) {
            self.record_progress(message, stored.revision, progress, now)
                .await;
        }
        self.release_lease(message, hold, now).await;

        if let Err(error) = delivery.in_flight.nack(after).await {
            self.observe_port_call_failure(message, now, Failure::new("nack_failed", error));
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
        let now = self.engine.backend.clock.now().await;

        let written = self
            .engine
            .backend
            .progress
            .write(&message.task, stored.revision, &progress)
            .await?;
        if let WriteOutcome::Conflict = written {
            bail!("another delivery of the task changed its progress");
        }

        let moved = message.move_to(to.clone());
        self.engine.backend.queue.publish(moved).await?;

        if let Err(error) = delivery.in_flight.ack().await {
            self.observe_port_call_failure(message, now, Failure::new("ack_failed", error));
        }
        self.release_lease(message, hold, now).await;
        Ok(())
    }

    async fn close_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        stored: &Versioned<TaskProgress>,
        now: SystemTime,
    ) -> bool {
        let message = &delivery.message;

        if stored.value.is_some()
            && let Err(error) = self
                .engine
                .backend
                .progress
                .delete(&message.task, stored.revision)
                .await
        {
            let failure = Failure::new("progress_delete_failed", error);
            self.observe_port_call_failure(message, now, failure);
        }

        if let Err(error) = delivery.in_flight.ack().await {
            self.observe_port_call_failure(message, now, Failure::new("ack_failed", error));
        }

        self.release_lease(message, hold, now).await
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
        now: SystemTime,
    ) {
        let written = self
            .engine
            .backend
            .progress
            .write(&message.task, expected, &progress)
            .await;
        let failure = match written {
            Ok(WriteOutcome::Written(_)) => return,
            Ok(WriteOutcome::Conflict) => Failure::new(
                "progress_conflict",
                "another delivery of the task changed its progress",
            ),
            Err(error) => Failure::new("progress_write_failed", error),
        };
        self.observe_port_call_failure(message, now, failure);
    }

    async fn release_lease(
        &self,
        message: &TaskMessage,
        hold: Option<&Hold>,
        now: SystemTime,
    ) -> bool {
        let Some(hold) = hold else {
            return false;
        };
        match self.leases.release(hold, &message.worker_key()).await {
            Ok(released) => released,
            Err(error) => {
                let failure = Failure::new("lease_release_failed", error);
                self.observe_port_call_failure(message, now, failure);
                false
            }
        }
    }

    async fn read_stored_progress(&self, delivery: &Delivery) -> Versioned<TaskProgress> {
        if !delivery.is_redelivery() && delivery.message.moves == 0 {
            return Versioned::absent();
        }

        let message = &delivery.message;
        match self.engine.backend.progress.read(&message.task).await {
            Ok(stored) => stored,
            Err(error) => {
                let now = self.engine.backend.clock.now().await;
                let failure = Failure::new("progress_read_failed", error);
                self.observe_port_call_failure(message, now, failure);
                Versioned::absent()
            }
        }
    }

    async fn abandon_run(&self, message: &TaskMessage, kind: &'static str, error: impl Display) {
        let now = self.engine.backend.clock.now().await;
        let abandoned = TaskStep::Abandoned(Failure::new(kind, error));
        self.engine
            .observer
            .observe(&EngineEvent::of_task(message, now, abandoned));
    }

    fn observe_port_call_failure(&self, message: &TaskMessage, at: SystemTime, failure: Failure) {
        let failed = TaskStep::PortCallFailed(failure);
        self.engine
            .observer
            .observe(&EngineEvent::of_task(message, at, failed));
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

async fn run_attempt<A: Access>(
    clock: &dyn Clock,
    worker: &dyn ErasedWorker<A>,
    ctx: &TaskContext<A>,
    input: &[u8],
    timeout: Duration,
) -> Attempt {
    tokio::select! {
        biased;
        ran = AssertUnwindSafe(worker.run(ctx, input)).catch_unwind() => match ran {
            Ok(Ok(outcome)) => Attempt::Finished(outcome),
            Ok(Err(error)) => Attempt::Failed(FailedRun::Error(error)),
            Err(payload) => Attempt::Failed(FailedRun::Panicked {
                message: describe_panic(payload),
            }),
        },
        () = clock.sleep(timeout) => Attempt::Failed(FailedRun::TimedOut),
    }
}
