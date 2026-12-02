mod registry;
mod validate;

use std::sync::Arc;

use crate::config::{EngineConfig, LaneConfig};
use crate::event::{LogObserver, Observer, Observers};
use crate::lane::{Lane, LaneId};
use crate::planner::Planner;
use crate::reconciler::Reconciler;
use crate::worker::Worker;

pub use validate::BuildError;

pub(crate) use registry::{ErasedPlanner, ErasedWorker, RegisteredWorker, Registry};

use registry::{PlannerEntry, ReconcilerEntry, WorkerEntry};

pub struct Engine {
    pub(crate) registry: Arc<Registry>,
    pub(crate) config: EngineConfig,
    pub(crate) observer: Arc<dyn Observer>,
}

#[derive(Clone, Default)]
pub struct EngineBuilder {
    config: EngineConfig,
    workers: Vec<WorkerEntry>,
    planners: Vec<PlannerEntry>,
    reconcilers: Vec<ReconcilerEntry>,
    pools: Vec<&'static str>,
    observers: Vec<Arc<dyn Observer>>,
}

impl Engine {
    pub fn builder() -> EngineBuilder {
        EngineBuilder::default()
    }
}

impl EngineBuilder {
    pub fn config(mut self, config: EngineConfig) -> Self {
        self.config = config;
        self
    }

    pub fn module(mut self, register: impl FnOnce(&mut EngineBuilder)) -> Self {
        register(&mut self);
        self
    }

    pub fn worker<W: Worker>(&mut self, worker: W) -> &mut Self {
        self.workers.push(WorkerEntry::of(worker));
        self
    }

    pub fn planner<P: Planner>(&mut self, planner: P) -> &mut Self {
        self.planners.push(PlannerEntry::of(planner));
        self
    }

    pub fn reconciler<R: Reconciler>(&mut self, reconciler: R) -> &mut Self {
        self.reconcilers.push(ReconcilerEntry::of(reconciler));
        self
    }

    pub fn pool(&mut self, name: &'static str) -> &mut Self {
        self.pools.push(name);
        self
    }

    pub fn observer<O: Observer>(&mut self, observer: O) -> &mut Self {
        self.observers.push(Arc::new(observer));
        self
    }

    pub(crate) fn fill_worker_lanes(mut self, lane: &LaneConfig) -> Self {
        for entry in &self.workers {
            for name in [Lane::DEFAULT, Lane::BACKFILL] {
                self.config
                    .lanes
                    .entry(LaneId::new(entry.name, name))
                    .or_insert_with(|| lane.clone());
            }
        }
        self
    }

    pub fn build(self) -> Result<Engine, BuildError> {
        validate::reject_invalid_or_duplicate_names(&self)?;
        validate::reject_unknown_lanes(&self)?;
        validate::reject_lanes_older_than_max_task_age(&self)?;
        validate::reject_unregistered_pools(&self)?;
        validate::reject_done_triggers_on_unknown_workers(&self)?;
        validate::reject_empty_trigger_batches(&self)?;
        validate::reject_unconfigured_timers(&self)?;
        validate::reject_tables_with_two_writers(&self)?;
        let registry =
            Registry::from_entries(self.workers, self.planners, self.reconcilers, self.pools);
        let mut observers: Vec<Arc<dyn Observer>> = vec![Arc::new(LogObserver)];
        observers.extend(self.observers);
        Ok(Engine {
            registry: Arc::new(registry),
            config: self.config,
            observer: Arc::new(Observers::new(observers)),
        })
    }
}
