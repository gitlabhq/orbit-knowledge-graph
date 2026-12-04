use std::future::{Future, IntoFuture};
use std::pin::Pin;

use anyhow::bail;

use crate::backend::Backend;
use crate::builder::{Engine, ErasedPlanner};
use crate::event::{EngineEvent, Observer, TaskStep};
use crate::lane::Lane;
use crate::ledger::{Ledger, LedgerEntry};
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
            let observer = self.observer.as_ref();
            submit_task(
                &self.backend,
                self.ledger.as_ref(),
                observer,
                JobId::open(),
                task.tenant,
                task.input,
                task.lane,
            )
            .await?;
        }
        Ok(plan.next_page)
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
            let observer = engine.observer.as_ref();
            let job = JobId::open();
            let ledger = engine.ledger.as_ref();
            submit_task(
                &engine.backend,
                ledger,
                observer,
                job,
                self.tenant,
                input,
                self.lane,
            )
            .await
        })
    }
}

pub(crate) async fn submit_task(
    backend: &Backend,
    ledger: &dyn Ledger,
    observer: &dyn Observer,
    job: JobId,
    tenant: Tenant,
    input: TaskInput,
    lane: Lane,
) -> anyhow::Result<TaskId> {
    let now = backend.clock.now().await;
    let message = TaskMessage::from_input(job, tenant, input, lane, now);
    let (to_publish, already_pending) = match backend.pending.add_unless_pending(message).await? {
        PendingTask::Added(message) => (message, false),
        PendingTask::AlreadyPending(old) => (old, true),
    };
    ledger.record(LedgerEntry::submitted(&to_publish)).await?;
    let submitted = TaskStep::Submitted { already_pending };
    observer.observe(&EngineEvent::of_task(&to_publish, now, submitted));

    let task = to_publish.task;
    let now = backend.clock.now().await;
    let published = EngineEvent::of_task(&to_publish, now, TaskStep::Published);
    backend.queue.publish(to_publish).await?;
    observer.observe(&published);
    Ok(task)
}
