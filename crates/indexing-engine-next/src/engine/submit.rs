use std::future::{Future, IntoFuture};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::time::{Duration, SystemTime};

use anyhow::{anyhow, bail};
use futures::FutureExt;
use tracing::Instrument;

use super::schedule::elapsed_since;
use super::{Engine, ErasedPlanner, TriggerKind, describe_panic};
use crate::api::Failure;
use crate::api::lane::Lane;
use crate::api::payload::{TaskInput, Tenant};
use crate::api::planner::PlanError;
use crate::api::trigger::Fired;
use crate::api::worker::{Worker, encode_input};
use crate::api::{JobId, TaskId};
use crate::ports::ledger::LedgerEntry;
use crate::ports::queue::{TaskMessage, WorkerKey};
use crate::ports::store::{DeleteOutcome, TypedStore, WriteOutcome};

pub struct SubmitTask<'a, W: Worker> {
    engine: &'a Engine,
    tenant: Tenant,
    input: W::Input,
    lane: Lane,
}

pub(crate) struct PlanReport {
    pub(crate) next_page: Option<String>,
    pub(crate) tasks: usize,
}

enum PendingTask {
    Added(TaskMessage),
    AlreadyPending(TaskMessage),
}

impl Engine {
    pub fn submit<W: Worker>(&self, tenant: Tenant, input: W::Input) -> SubmitTask<'_, W> {
        SubmitTask {
            engine: self,
            tenant,
            input,
            lane: Lane::DEFAULT,
        }
    }

    pub(crate) async fn fire_and_observe_planner(
        &self,
        planner_name: &'static str,
        planner: &dyn ErasedPlanner,
        fired: Fired,
        kind: TriggerKind,
        retry_after: Option<Duration>,
    ) -> Result<PlanReport, PlanError> {
        let started = self.backend.clock.now().await;
        match self.fire_planner(planner_name, planner, fired, kind).await {
            Ok(report) => {
                let now = self.backend.clock.now().await;
                self.telemetry.record_trigger_planned(
                    planner_name,
                    kind,
                    elapsed_since(started, now),
                    report.tasks,
                    0,
                );
                Ok(report)
            }
            Err(error) => {
                let now = self.backend.clock.now().await;
                let failure = Failure::new("plan_failed", &error);
                self.telemetry.record_trigger_plan_failed(
                    planner_name,
                    kind,
                    now,
                    &failure,
                    retry_after,
                );
                Err(error)
            }
        }
    }

    pub(crate) async fn fire_planner(
        &self,
        planner_name: &'static str,
        planner: &dyn ErasedPlanner,
        fired: Fired,
        kind: TriggerKind,
    ) -> Result<PlanReport, PlanError> {
        let span = orbit_log_fields::info_span!(
            "engine.plan",
            safe(TASK) = planner_name,
            safe(TRIGGER) = kind.as_str(),
        );
        async move {
            let plan = match AssertUnwindSafe(planner.plan(fired)).catch_unwind().await {
                Ok(result) => result?,
                Err(payload) => {
                    return Err(PlanError::from(anyhow!(
                        "planner panicked: {}",
                        describe_panic(payload)
                    )));
                }
            };
            let tasks = plan.tasks.len();
            for task in plan.tasks {
                self.submit_task(JobId::open(), task.tenant, task.input, task.lane)
                    .await?;
            }
            Ok(PlanReport {
                next_page: plan.next_page,
                tasks,
            })
        }
        .instrument(span)
        .await
    }

    pub(crate) async fn observe_planned(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        started: SystemTime,
        tasks: usize,
        events: usize,
    ) {
        let now = self.backend.clock.now().await;
        self.telemetry.record_trigger_planned(
            planner,
            kind,
            elapsed_since(started, now),
            tasks,
            events,
        );
    }

    pub(super) async fn submit_task(
        &self,
        job: JobId,
        tenant: Tenant,
        input: TaskInput,
        lane: Lane,
    ) -> anyhow::Result<TaskId> {
        let now = self.backend.clock.now().await;
        let message = TaskMessage::from_input(job, tenant, input, lane, now);
        let pending = self.backend.pending();
        let (to_publish, already_pending) = match add_unless_pending(&pending, message).await? {
            PendingTask::Added(message) => (message, false),
            PendingTask::AlreadyPending(old) => (old, true),
        };
        self.ledger
            .record(LedgerEntry::submitted(&to_publish))
            .await?;
        self.telemetry
            .record_task_submitted(&to_publish, now, already_pending);

        let task = to_publish.task;
        let job = to_publish.job;
        let worker = to_publish.worker.clone();
        let lane = to_publish.lane.clone();
        self.backend.queue.publish(to_publish).await?;
        self.telemetry
            .record_task_published(task, job, &worker, &lane);
        Ok(task)
    }
}

impl<W: Worker> SubmitTask<'_, W> {
    pub fn lane(mut self, lane: Lane) -> Self {
        self.lane = lane;
        self
    }
}

impl<'a, W: Worker> IntoFuture for SubmitTask<'a, W> {
    type Output = anyhow::Result<TaskId>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let engine = self.engine;
            if engine.registry.find_worker(W::NAME).is_none() {
                bail!("no module registered the worker {}", W::NAME);
            }
            let input = encode_input::<W>(&self.input)?;
            engine
                .submit_task(JobId::open(), self.tenant, input, self.lane)
                .await
        })
    }
}

async fn add_unless_pending(
    store: &TypedStore<WorkerKey, TaskMessage>,
    message: TaskMessage,
) -> anyhow::Result<PendingTask> {
    let key = message.worker_key();
    let entry = store.read(&key).await?;
    if let Some(already_pending) = entry.value {
        return Ok(PendingTask::AlreadyPending(already_pending));
    }
    let written = store.write(&key, entry.revision, &message).await?;
    if let WriteOutcome::Conflict = written {
        bail!("the pending task changed during the submit, so the trigger submits again");
    }
    Ok(PendingTask::Added(message))
}

pub(super) async fn clear_if_still_pending(
    store: &TypedStore<WorkerKey, TaskMessage>,
    message: &TaskMessage,
) -> anyhow::Result<bool> {
    let key = message.worker_key();
    let entry = store.read(&key).await?;
    let still_pending = entry
        .value
        .is_some_and(|pending| pending.task == message.task);
    if !still_pending {
        return Ok(false);
    }
    let deleted = store.delete(&key, entry.revision).await?;
    Ok(matches!(deleted, DeleteOutcome::Deleted))
}
