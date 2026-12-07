use std::future::{Future, IntoFuture};
use std::pin::Pin;

use anyhow::bail;

use super::{Engine, ErasedPlanner};
use crate::api::lane::Lane;
use crate::api::payload::{TaskInput, Tenant};
use crate::api::planner::PlanError;
use crate::api::trigger::Fired;
use crate::api::worker::{Worker, encode_input};
use crate::api::{JobId, TaskId};
use crate::ports::ledger::LedgerEntry;
use crate::ports::observer::{EngineEvent, TaskStep};
use crate::ports::queue::{TaskMessage, WorkerKey};
use crate::ports::store::{DeleteOutcome, VersionedStore, WriteOutcome};

pub struct SubmitTask<'a, W: Worker> {
    engine: &'a Engine,
    tenant: Tenant,
    input: W::Input,
    lane: Lane,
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

    pub async fn replay(&self, tenant: &Tenant, task: TaskId) -> anyhow::Result<TaskId> {
        let Some(end) = self.ledger.task_end(tenant, task).await? else {
            bail!(
                "the ledger has no task {} of the tenant {tenant}",
                task.as_uuid()
            );
        };
        let Some(worker) = self.registry.find_worker_name(&end.worker) else {
            bail!("no module registered the worker {}", end.worker);
        };
        let input = TaskInput {
            worker,
            key: end.key,
            bytes: end.input,
        };
        self.submit_task(JobId::open(), end.tenant, input, end.lane, Some(task))
            .await
    }

    pub(crate) async fn fire_planner(
        &self,
        planner: &dyn ErasedPlanner,
        fired: Fired,
    ) -> Result<Option<String>, PlanError> {
        let plan = planner.plan(fired).await?;
        for task in plan.tasks {
            self.submit_task(JobId::open(), task.tenant, task.input, task.lane, None)
                .await?;
        }
        Ok(plan.next_page)
    }

    pub(super) async fn submit_task(
        &self,
        job: JobId,
        tenant: Tenant,
        input: TaskInput,
        lane: Lane,
        replay_of: Option<TaskId>,
    ) -> anyhow::Result<TaskId> {
        let now = self.backend.clock.now().await;
        let message = TaskMessage::from_input(job, tenant, input, lane, now);
        let (to_publish, already_pending, replay_of) =
            match add_unless_pending(self.backend.pending.as_ref(), message).await? {
                PendingTask::Added(message) => (message, false, replay_of),
                PendingTask::AlreadyPending(old) => (old, true, None),
            };
        self.ledger
            .record(LedgerEntry::submitted(&to_publish, replay_of))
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
                .submit_task(JobId::open(), self.tenant, input, self.lane, None)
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
