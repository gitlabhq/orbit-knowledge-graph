use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::api::planner::{Plan, PlanContext, PlanError, Planner};
use crate::api::reconciler::{ReconcileContext, ReconcileError, Reconciler};
use crate::api::trigger::{Fired, Trigger};
use crate::api::worker::{
    Access, EncodedOutcome, Exclusive, Sealed, Shared, TaskContext, TaskError, Worker,
    WorkerVisitor,
};

pub(crate) struct Registry {
    workers: BTreeMap<&'static str, WorkerEntry>,
    planners: BTreeMap<&'static str, PlannerEntry>,
    reconcilers: BTreeMap<&'static str, ReconcilerEntry>,
    pools: BTreeSet<&'static str>,
    done_listeners: BTreeSet<&'static str>,
}

#[derive(Clone)]
pub(crate) struct WorkerEntry {
    pub(crate) name: &'static str,
    worker: RegisteredWorker,
}

#[derive(Clone)]
pub(crate) enum RegisteredWorker {
    Exclusive(Arc<dyn ErasedWorker<Exclusive>>),
    Shared(Arc<dyn ErasedWorker<Shared>>),
}

#[derive(Clone)]
pub(crate) struct PlannerEntry {
    pub(crate) name: &'static str,
    pub(crate) triggers: Vec<Trigger>,
    pub(crate) planner: Arc<dyn ErasedPlanner>,
}

#[derive(Clone)]
pub(crate) struct ReconcilerEntry {
    pub(crate) name: &'static str,
    pub(crate) writes: &'static [&'static str],
    pub(crate) every: Duration,
    pub(crate) reconciler: Arc<dyn ErasedReconciler>,
}

#[async_trait]
pub(crate) trait ErasedWorker<A: Access>: Send + Sync {
    async fn run(&self, ctx: &TaskContext<A>, input: &[u8]) -> Result<EncodedOutcome, TaskError>;
}

#[async_trait]
pub(crate) trait ErasedPlanner: Send + Sync {
    async fn plan(&self, fired: Fired) -> Result<Plan, PlanError>;
}

#[async_trait]
pub(crate) trait ErasedReconciler: Send + Sync {
    async fn reconcile(&self, ctx: &ReconcileContext) -> Result<(), ReconcileError>;
}

impl Registry {
    pub(crate) fn from_entries(
        workers: Vec<WorkerEntry>,
        planners: Vec<PlannerEntry>,
        reconcilers: Vec<ReconcilerEntry>,
        pools: Vec<&'static str>,
    ) -> Self {
        let done_listeners = planners
            .iter()
            .flat_map(|entry| entry.triggers.iter())
            .filter_map(|trigger| match trigger {
                Trigger::Done(done) => Some(done.worker()),
                Trigger::Stream { .. } | Trigger::Timer(_) => None,
            })
            .collect();
        Self {
            workers: workers
                .into_iter()
                .map(|entry| (entry.name, entry))
                .collect(),
            planners: planners
                .into_iter()
                .map(|entry| (entry.name, entry))
                .collect(),
            reconcilers: reconcilers
                .into_iter()
                .map(|entry| (entry.name, entry))
                .collect(),
            pools: pools.into_iter().collect(),
            done_listeners,
        }
    }

    pub(crate) fn find_worker(&self, name: &str) -> Option<&RegisteredWorker> {
        self.workers.get(name).map(|entry| &entry.worker)
    }

    pub(crate) fn find_planner(&self, name: &str) -> Option<&Arc<dyn ErasedPlanner>> {
        self.planners.get(name).map(|entry| &entry.planner)
    }

    pub(crate) fn list_registered_pools(&self) -> &BTreeSet<&'static str> {
        &self.pools
    }

    pub(crate) fn list_planners(&self) -> impl Iterator<Item = &PlannerEntry> {
        self.planners.values()
    }

    pub(crate) fn list_reconcilers(&self) -> impl Iterator<Item = &ReconcilerEntry> {
        self.reconcilers.values()
    }

    pub(crate) fn has_done_listener(&self, worker: &str) -> bool {
        self.done_listeners.contains(worker)
    }
}

impl WorkerEntry {
    pub(crate) fn of<W: Worker>(worker: W) -> Self {
        Self {
            name: W::NAME,
            worker: <W::Access as Sealed>::visit_worker(worker, RegisterWorker),
        }
    }
}

struct RegisterWorker;

impl WorkerVisitor for RegisterWorker {
    type Output = RegisteredWorker;

    fn visit_exclusive<W: Worker<Access = Exclusive>>(self, worker: W) -> RegisteredWorker {
        RegisteredWorker::Exclusive(Arc::new(worker))
    }

    fn visit_shared<W: Worker<Access = Shared>>(self, worker: W) -> RegisteredWorker {
        RegisteredWorker::Shared(Arc::new(worker))
    }
}

impl PlannerEntry {
    pub(crate) fn of<P: Planner>(planner: P) -> Self {
        Self {
            name: P::NAME,
            triggers: P::triggers(),
            planner: Arc::new(planner),
        }
    }
}

impl ReconcilerEntry {
    pub(crate) fn of<R: Reconciler>(reconciler: R) -> Self {
        Self {
            name: R::NAME,
            writes: R::WRITES,
            every: R::EVERY,
            reconciler: Arc::new(reconciler),
        }
    }
}

#[async_trait]
impl<W: Worker> ErasedWorker<W::Access> for W {
    async fn run(
        &self,
        ctx: &TaskContext<W::Access>,
        input: &[u8],
    ) -> Result<EncodedOutcome, TaskError> {
        let input: W::Input = serde_json::from_slice(input).map_err(TaskError::permanent)?;
        Worker::run(self, ctx, input).await?.encode()
    }
}

#[async_trait]
impl<P: Planner> ErasedPlanner for P {
    async fn plan(&self, fired: Fired) -> Result<Plan, PlanError> {
        let mut ctx = PlanContext::for_fired(&fired);
        Planner::plan(self, &mut ctx, fired).await?;
        ctx.into_plan()
    }
}

#[async_trait]
impl<R: Reconciler> ErasedReconciler for R {
    async fn reconcile(&self, ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        Reconciler::reconcile(self, ctx).await
    }
}
