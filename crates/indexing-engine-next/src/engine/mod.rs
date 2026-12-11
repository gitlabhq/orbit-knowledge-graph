mod loops;
mod registry;
mod schedule;
mod submit;
mod validate;

use std::sync::Arc;

use uuid::Uuid;

use crate::api::config::{EngineConfig, LaneConfig};
use crate::api::lane::{Lane, LaneId};
use crate::api::planner::Planner;
use crate::api::reconciler::Reconciler;
use crate::api::worker::Worker;
use crate::ports::Backend;
use crate::ports::ledger::{Ledger, LogLedger};
use crate::ports::observer::{LogObserver, MetricsObserver, Observer, Observers};
use crate::protocol::lease::HolderId;

pub use submit::SubmitTask;
pub use validate::BuildError;

pub(crate) use loops::list_event_sources;
pub(crate) use registry::{
    ErasedPlanner, ErasedWorker, ReconcilerEntry, RegisteredWorker, Registry,
};

use registry::{PlannerEntry, WorkerEntry};

#[derive(Clone)]
pub struct Engine {
    pub(crate) registry: Arc<Registry>,
    pub(crate) config: EngineConfig,
    pub(crate) observer: Arc<dyn Observer>,
    pub(crate) backend: Backend,
    pub(crate) ledger: Arc<dyn Ledger>,
    pub(crate) holder: HolderId,
}

#[derive(Clone, Default)]
pub struct EngineBuilder {
    config: EngineConfig,
    module: Module,
    observers: Vec<Arc<dyn Observer>>,
    ledger: Option<Arc<dyn Ledger>>,
    holder: Option<HolderId>,
}

#[derive(Clone, Default)]
pub struct Module {
    workers: Vec<WorkerEntry>,
    planners: Vec<PlannerEntry>,
    reconcilers: Vec<ReconcilerEntry>,
    pools: Vec<&'static str>,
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

    pub fn ledger<L: Ledger + 'static>(mut self, ledger: L) -> Self {
        self.ledger = Some(Arc::new(ledger));
        self
    }

    pub fn observer<O: Observer>(mut self, observer: O) -> Self {
        self.observers.push(Arc::new(observer));
        self
    }

    pub fn holder(mut self, holder: HolderId) -> Self {
        self.holder = Some(holder);
        self
    }

    pub fn module(mut self, register: impl FnOnce(&mut Module)) -> Self {
        register(&mut self.module);
        self
    }

    pub(crate) fn run_planners(mut self) -> Self {
        self.config.planner = true;
        self
    }

    pub(crate) fn default_ledger(mut self, ledger: Arc<dyn Ledger>) -> Self {
        self.ledger.get_or_insert(ledger);
        self
    }

    pub(crate) fn fill_worker_lanes(mut self, lane: &LaneConfig) -> Self {
        for entry in &self.module.workers {
            for name in [Lane::DEFAULT, Lane::BACKFILL] {
                self.config
                    .lanes
                    .entry(LaneId::new(entry.name, name))
                    .or_insert_with(|| lane.clone());
            }
        }
        self
    }

    pub fn build(self, backend: Backend) -> Result<Engine, BuildError> {
        validate::reject_invalid_or_duplicate_names(&self)?;
        validate::reject_unknown_lanes(&self)?;
        validate::reject_lanes_older_than_max_lane_age(&self)?;
        validate::reject_unregistered_pools(&self)?;
        validate::reject_done_triggers_on_unknown_workers(&self)?;
        validate::reject_empty_trigger_batches(&self)?;
        validate::reject_unconfigured_timers(&self)?;
        validate::reject_tables_with_two_writers(&self)?;
        validate::reject_reconcilers_more_frequent_than_a_tick(&self)?;
        let registry = Registry::from_entries(
            self.module.workers,
            self.module.planners,
            self.module.reconcilers,
            self.module.pools,
        );
        let mut observers: Vec<Arc<dyn Observer>> =
            vec![Arc::new(LogObserver), Arc::new(MetricsObserver::new())];
        observers.extend(self.observers);
        let ledger = self.ledger.unwrap_or_else(|| Arc::new(LogLedger));
        let holder = self
            .holder
            .unwrap_or_else(|| HolderId::new(Uuid::now_v7().to_string()));
        Ok(Engine {
            registry: Arc::new(registry),
            config: self.config,
            observer: Arc::new(Observers::new(observers)),
            backend,
            ledger,
            holder,
        })
    }
}

impl Module {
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
}

pub(crate) fn describe_panic(payload: Box<dyn std::any::Any + Send>) -> String {
    match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => match payload.downcast::<&'static str>() {
            Ok(message) => (*message).to_owned(),
            Err(_) => "panic payload was not a string".to_owned(),
        },
    }
}
