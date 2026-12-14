mod loops;
mod registry;
mod schedule;
mod submit;
pub(crate) mod telemetry;
mod validate;

use std::sync::Arc;

use opentelemetry::metrics::Meter;
use uuid::Uuid;

use crate::api::config::EngineConfig;
#[cfg(any(test, feature = "testkit"))]
use crate::api::config::LaneConfig;
#[cfg(any(test, feature = "testkit"))]
use crate::api::lane::{Lane, LaneId};
use crate::api::planner::Planner;
use crate::api::reconciler::Reconciler;
use crate::api::worker::Worker;
use crate::ports::Backend;
use crate::ports::ledger::{Ledger, LogLedger};
use crate::protocol::lease::HolderId;

pub use submit::SubmitTask;
pub use validate::BuildError;

#[cfg(any(test, feature = "testkit"))]
pub(crate) use loops::list_event_sources;
pub(crate) use registry::{ErasedPlanner, ErasedWorker, ReconcilerEntry, Registry};
#[cfg(any(test, feature = "testkit"))]
pub(crate) use telemetry::Timeline;
pub(crate) use telemetry::{ReconcileFailure, Telemetry, TriggerKind};

use registry::{PlannerEntry, WorkerEntry};

#[derive(Clone)]
pub struct Engine {
    pub(crate) registry: Arc<Registry>,
    pub(crate) config: EngineConfig,
    pub(crate) telemetry: Telemetry,
    pub(crate) backend: Backend,
    pub(crate) ledger: Arc<dyn Ledger>,
    pub(crate) holder: HolderId,
}

#[derive(Clone, Default)]
pub struct EngineBuilder {
    config: EngineConfig,
    module: Module,
    telemetry: Option<Telemetry>,
    #[cfg(any(test, feature = "testkit"))]
    timeline: Option<Arc<Timeline>>,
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

    pub fn meter(mut self, meter: &Meter) -> Self {
        self.telemetry = Some(Telemetry::with_meter(meter));
        self
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn timeline(mut self, timeline: Arc<Timeline>) -> Self {
        self.timeline = Some(timeline);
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

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn run_planners(mut self) -> Self {
        self.config.planner = true;
        self
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn default_ledger(mut self, ledger: Arc<dyn Ledger>) -> Self {
        self.ledger.get_or_insert(ledger);
        self
    }

    #[cfg(any(test, feature = "testkit"))]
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
        let registry = validate::build_registry(self.module, &self.config)?;
        let telemetry = self.telemetry.unwrap_or_default();
        #[cfg(any(test, feature = "testkit"))]
        let telemetry = telemetry.with_timeline(self.timeline);
        let ledger = self.ledger.unwrap_or_else(|| Arc::new(LogLedger));
        let holder = self
            .holder
            .unwrap_or_else(|| HolderId::new(Uuid::now_v7().to_string()));
        Ok(Engine {
            registry: Arc::new(registry),
            config: self.config,
            telemetry,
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
