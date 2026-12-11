use std::future::{Future, IntoFuture};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::time::SystemTime;

use anyhow::{anyhow, bail};
use futures::FutureExt;
use tracing::Instrument;

use super::schedule::elapsed_since;
use super::{Engine, ErasedPlanner, describe_panic};
use crate::api::lane::Lane;
use crate::api::payload::{TaskInput, Tenant};
use crate::api::planner::PlanError;
use crate::api::trigger::Fired;
use crate::api::worker::{Worker, encode_input};
use crate::api::{JobId, TaskId};
use crate::ports::ledger::LedgerEntry;
use crate::ports::observer::{EngineEvent, TaskStep, TriggerEvent, TriggerKind, TriggerStep};
use crate::ports::queue::{TaskMessage, WorkerKey};
use crate::ports::store::{DeleteOutcome, VersionedStore, WriteOutcome};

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
        let step = TriggerStep::Planned {
            kind,
            duration: elapsed_since(started, now),
            tasks,
            events,
        };
        let event = TriggerEvent {
            at: now,
            planner,
            step,
        };
        self.observer.observe(&EngineEvent::Trigger(event));
    }

    pub(crate) async fn observe_trigger_step(&self, planner: &'static str, step: TriggerStep) {
        let event = TriggerEvent {
            at: self.backend.clock.now().await,
            planner,
            step,
        };
        self.observer.observe(&EngineEvent::Trigger(event));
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
        let (to_publish, already_pending) =
            match add_unless_pending(self.backend.pending.as_ref(), message).await? {
                PendingTask::Added(message) => (message, false),
                PendingTask::AlreadyPending(old) => (old, true),
            };
        self.ledger
            .record(LedgerEntry::submitted(&to_publish))
            .await?;
        let submitted = TaskStep::Submitted { already_pending };
        self.observer
            .observe(&EngineEvent::of_task(&to_publish, now, submitted));

        let task = to_publish.task;
        let now = self.backend.clock.now().await;
        let published = EngineEvent::of_task(&to_publish, now, TaskStep::Published);
        self.backend.queue.publish(to_publish).await?;
        self.observer.observe(&published);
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
    store: &dyn VersionedStore<WorkerKey, TaskMessage>,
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
    store: &dyn VersionedStore<WorkerKey, TaskMessage>,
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
