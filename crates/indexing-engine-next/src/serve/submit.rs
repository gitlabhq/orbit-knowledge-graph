use std::future::{Future, IntoFuture};
use std::pin::Pin;

use anyhow::bail;

use crate::builder::{Engine, ErasedPlanner};
use crate::event::{EngineEvent, TaskStep};
use crate::lane::Lane;
use crate::ledger::LedgerEntry;
use crate::payload::{TaskInput, Tenant};
use crate::pending::PendingTask;
use crate::planner::PlanError;
use crate::task::{JobId, TaskId, TaskMessage};
use crate::trigger::Fired;
use crate::worker::{Worker, encode_input};

pub struct SubmitTask<'a, W: Worker> {
    engine: &'a Engine,
    tenant: Tenant,
    input: W::Input,
    lane: Lane,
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
        planner: &dyn ErasedPlanner,
        fired: Fired,
    ) -> Result<Option<String>, PlanError> {
        let plan = planner.plan(fired).await?;
        for task in plan.tasks {
            self.submit_task(JobId::open(), task.tenant, task.input, task.lane)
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
    ) -> anyhow::Result<TaskId> {
        let now = self.backend.clock.now().await;
        let message = TaskMessage::from_input(job, tenant, input, lane, now);
        let (to_publish, already_pending) =
            match self.backend.pending.add_unless_pending(message).await? {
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
