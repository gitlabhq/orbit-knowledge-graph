use std::fmt::Display;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use super::Runner;
use crate::builder::{ErasedWorker, RegisteredWorker};
use crate::config::LaneConfig;
use crate::event::{Failure, TaskStep};
use crate::lease::{Acquisition, Hold};
use crate::next_step::{Attempt, FailedRun, NextStep};
use crate::submit::submit_task;
use crate::task::{Delivery, TaskMessage, TaskProgress};
use crate::versioned::{Revision, Versioned, WriteOutcome};
use crate::worker::{Access, EncodedOutcome, Exclusive, Shared, TaskContext, TaskError};

impl Runner {
    pub(super) async fn run_delivered_task(
        self: Arc<Self>,
        delivery: Delivery,
        lane: Arc<LaneConfig>,
    ) {
        let Some(worker) = self.registry.find_worker(&delivery.message.worker).cloned() else {
            let missing = TaskError::incompatible("no module on this pod registered the worker");
            let attempt = Attempt::Failed(FailedRun::Error(missing));
            return self.settle(&delivery, None, attempt, &lane).await;
        };

        match worker {
            RegisteredWorker::Exclusive(worker) => {
                self.run_with_lease(worker.as_ref(), delivery, &lane).await;
            }
            RegisteredWorker::Shared(worker) => {
                self.run_without_lease(worker.as_ref(), delivery, &lane)
                    .await;
            }
        }
    }

    async fn run_with_lease(
        &self,
        worker: &dyn ErasedWorker<Exclusive>,
        delivery: Delivery,
        lane: &LaneConfig,
    ) {
        let message = &delivery.message;
        let in_flight = delivery.in_flight.as_ref();

        let acquired = self.leases.acquire_or_give_back(message, in_flight).await;
        let mut hold = match acquired {
            Ok(Acquisition::Held(hold)) => hold,
            Ok(Acquisition::GivenBack) => return,
            Err(error) => return self.abandon_run(message, "lease_failed", error).await,
        };
        let started_at = match self.start_task(message).await {
            Ok(started_at) => started_at,
            Err(error) => return self.abandon_run(message, "start_failed", error).await,
        };

        let ctx = TaskContext::new(Arc::clone(&self.pools), Exclusive::new(hold.fence()));
        let attempt = tokio::select! {
            biased;
            () = self.leases.renew_while_running(&mut hold, message, in_flight, started_at) => return,
            attempt = run_attempt(worker, &ctx, &message.input, lane.timeout) => attempt,
        };

        self.settle(&delivery, Some(&hold), attempt, lane).await;
    }

    async fn run_without_lease(
        &self,
        worker: &dyn ErasedWorker<Shared>,
        delivery: Delivery,
        lane: &LaneConfig,
    ) {
        let message = &delivery.message;
        if let Err(error) = self.start_task(message).await {
            return self.abandon_run(message, "start_failed", error).await;
        }

        let ctx = TaskContext::new(Arc::clone(&self.pools), Shared);
        let attempt = run_attempt(worker, &ctx, &message.input, lane.timeout).await;

        self.settle(&delivery, None, attempt, lane).await;
    }

    async fn start_task(&self, message: &TaskMessage) -> anyhow::Result<SystemTime> {
        let now = self.ports.clock.now().await;
        let cleared_pending = self.ports.pending.clear_if_still_pending(message).await?;
        let waited = message.waited_until(now);
        let started = TaskStep::Started {
            cleared_pending,
            waited,
        };
        self.observer.observe(&message.build_event(now, started));
        Ok(now)
    }

    async fn settle(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        attempt: Attempt,
        lane: &LaneConfig,
    ) {
        let message = &delivery.message;
        let progress = match self.read_progress(delivery).await {
            Ok(progress) => progress,
            Err(error) => {
                return self
                    .abandon_run(message, "progress_read_failed", error)
                    .await;
            }
        };

        match attempt {
            Attempt::Finished(outcome) => {
                self.finish_task(delivery, hold, outcome, &progress).await
            }
            Attempt::Failed(failed) => {
                self.fail_task(delivery, hold, failed, &progress, lane)
                    .await
            }
        }
    }

    async fn finish_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        outcome: EncodedOutcome,
        progress: &Versioned<TaskProgress>,
    ) {
        let message = &delivery.message;
        for child in outcome.children {
            let tenant = message.tenant.clone();
            let lane = message.lane.clone();
            let submitted = submit_task(&self.ports, self.observer.as_ref(), tenant, child, lane);
            if let Err(error) = submitted.await {
                return self
                    .abandon_run(message, "child_submit_failed", error)
                    .await;
            }
        }

        let released_lease = self.close_task(delivery, hold, progress).await;

        let now = self.ports.clock.now().await;
        let finished = TaskStep::Finished { released_lease };
        self.observer.observe(&message.build_event(now, finished));
    }

    async fn fail_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        failed: FailedRun,
        progress: &Versioned<TaskProgress>,
        lane: &LaneConfig,
    ) {
        let message = &delivery.message;
        let failure = failed.build_failure();

        let now = self.ports.clock.now().await;
        let recorded = progress.value.unwrap_or(TaskProgress {
            attempts_used: 0,
            first_delivered_at: now,
        });
        let age = now
            .duration_since(recorded.first_delivered_at)
            .unwrap_or_default();
        let one_more_attempt = TaskProgress {
            attempts_used: recorded.attempts_used + 1,
            ..recorded
        };

        let next = NextStep::decide(failed, recorded.attempts_used, age, lane);
        match &next {
            NextStep::Retry { after } => {
                self.redeliver(delivery, hold, progress, one_more_attempt, *after)
                    .await;
            }
            NextStep::Redeliver { after } => {
                self.redeliver(delivery, hold, progress, recorded, *after)
                    .await;
            }
            NextStep::PauseLane { after } => {
                self.pause_lane(message, now + *after);
                self.redeliver(delivery, hold, progress, recorded, *after)
                    .await;
            }
            NextStep::MoveLane { to } => {
                let moved = message.move_to(to.clone());
                self.move_task(delivery, hold, progress, moved, one_more_attempt)
                    .await;
            }
            NextStep::DeadLetter { .. } => {
                self.close_task(delivery, hold, progress).await;
            }
        }

        let failed = TaskStep::Failed { failure, next };
        self.observer.observe(&message.build_event(now, failed));
    }

    async fn close_task(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        progress: &Versioned<TaskProgress>,
    ) -> bool {
        let message = &delivery.message;
        let now = self.ports.clock.now().await;

        if let Err(error) = delivery.in_flight.ack().await {
            self.observe_port_call_failure(message, now, Failure::new("ack_failed", error));
        }
        let released_lease = self.release_lease(message, hold, now).await;

        if progress.value.is_some()
            && let Err(error) = self
                .ports
                .progress
                .delete(&message.task, progress.revision)
                .await
        {
            let failure = Failure::new("progress_delete_failed", error);
            self.observe_port_call_failure(message, now, failure);
        }

        released_lease
    }

    async fn redeliver(
        &self,
        delivery: &Delivery,
        hold: Option<&Hold>,
        progress: &Versioned<TaskProgress>,
        next: TaskProgress,
        after: Duration,
    ) {
        let message = &delivery.message;
        let now = self.ports.clock.now().await;

        if progress.value != Some(next) {
            self.record_progress(message, progress.revision, next, now)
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
        progress: &Versioned<TaskProgress>,
        moved: TaskMessage,
        next: TaskProgress,
    ) {
        let message = &delivery.message;
        let now = self.ports.clock.now().await;

        self.record_progress(&moved, Revision(0), next, now).await;
        if let Err(error) = self.ports.queue.publish(moved).await {
            return self.abandon_run(message, "move_failed", error).await;
        }

        self.close_task(delivery, hold, progress).await;
    }

    async fn record_progress(
        &self,
        message: &TaskMessage,
        expected: Revision,
        next: TaskProgress,
        now: SystemTime,
    ) {
        let written = self
            .ports
            .progress
            .write(&message.task, expected, &next)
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

    async fn read_progress(&self, delivery: &Delivery) -> anyhow::Result<Versioned<TaskProgress>> {
        if !delivery.redelivered {
            return Ok(Versioned {
                value: None,
                revision: Revision(0),
            });
        }
        self.ports.progress.read(&delivery.message.task).await
    }

    async fn abandon_run(&self, message: &TaskMessage, kind: &'static str, error: impl Display) {
        let now = self.ports.clock.now().await;
        let abandoned = TaskStep::Abandoned(Failure::new(kind, error));
        self.observer.observe(&message.build_event(now, abandoned));
    }

    fn observe_port_call_failure(&self, message: &TaskMessage, at: SystemTime, failure: Failure) {
        let failed = TaskStep::PortCallFailed(failure);
        self.observer.observe(&message.build_event(at, failed));
    }
}

async fn run_attempt<A: Access>(
    worker: &dyn ErasedWorker<A>,
    ctx: &TaskContext<A>,
    input: &[u8],
    timeout: Duration,
) -> Attempt {
    match tokio::time::timeout(timeout, worker.run(ctx, input)).await {
        Ok(Ok(outcome)) => Attempt::Finished(outcome),
        Ok(Err(error)) => Attempt::Failed(FailedRun::Error(error)),
        Err(_) => Attempt::Failed(FailedRun::TimedOut),
    }
}
