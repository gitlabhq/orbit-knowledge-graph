use anyhow::bail;

use crate::builder::{Engine, ErasedPlanner};
use crate::event::{Observer, TaskStep};
use crate::lane::Lane;
use crate::ledger::JobId;
use crate::payload::{TaskInput, Tenant};
use crate::pending::PendingTask;
use crate::planner::PlanError;
use crate::ports::Ports;
use crate::task::{TaskId, TaskMessage};
use crate::trigger::Fired;
use crate::worker::Worker;

impl Engine {
    pub async fn submit<W: Worker>(
        &self,
        ports: &Ports,
        tenant: Tenant,
        input: &W::Input,
        lane: Lane,
    ) -> anyhow::Result<TaskId> {
        if self.registry.find_worker(W::NAME).is_none() {
            bail!("no module registered the worker {}", W::NAME);
        }
        let input = TaskInput::encode::<W>(input)?;
        let observer = self.observer.as_ref();
        submit_task(ports, observer, JobId::open(), tenant, input, lane).await
    }

    pub(crate) async fn fire_planner(
        &self,
        ports: &Ports,
        planner: &dyn ErasedPlanner,
        fired: Fired,
    ) -> Result<Option<String>, PlanError> {
        let plan = planner.plan(fired).await?;
        for task in plan.tasks {
            let observer = self.observer.as_ref();
            submit_task(
                ports,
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

pub(crate) async fn submit_task(
    ports: &Ports,
    observer: &dyn Observer,
    job: JobId,
    tenant: Tenant,
    input: TaskInput,
    lane: Lane,
) -> anyhow::Result<TaskId> {
    let now = ports.clock.now().await;
    let message = TaskMessage::from_input(job, tenant, input, lane, now);
    let (to_publish, already_pending) = match ports.pending.add_unless_pending(message).await? {
        PendingTask::Added(message) => {
            ports.ledger.record(message.build_submitted_entry()).await?;
            (message, false)
        }
        PendingTask::AlreadyPending(old) => (old, true),
    };
    let submitted = TaskStep::Submitted { already_pending };
    observer.observe(&to_publish.build_event(now, submitted));

    let task = to_publish.task;
    let now = ports.clock.now().await;
    let published = to_publish.build_event(now, TaskStep::Published);
    ports.queue.publish(to_publish).await?;
    observer.observe(&published);
    Ok(task)
}
