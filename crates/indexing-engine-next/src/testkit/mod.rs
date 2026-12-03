mod conformance;
pub mod events;
mod ledger;
pub mod memory;
mod port_faults;
pub mod simulation;
mod timeline;

use std::num::NonZeroU32;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use serde::Serialize;
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::backend::Backend;
use crate::builder::{Engine, EngineBuilder, ErasedPlanner, Module};
use crate::config::{EngineConfig, LaneConfig, PoolConfig, TimerConfig};
use crate::event::Observer;
use crate::lane::{Lane, LaneId};
use crate::lease::HolderId;
use crate::ledger::{JobSummary, Ledger};
use crate::payload::{Key, Tenant};
use crate::planner::{Plan, PlanError, Planner};
use crate::reconciler::{ReconcileBackend, ReconcileContext, Reconciler};
use crate::serve::list_event_sources;
use crate::stream::{EventConsumer, EventStream, StreamEvent};
use crate::trigger::Fired;
use crate::worker::Worker;

pub use ledger::{MemoryLedger, TaskSummary};
pub use port_faults::fail_every_nth_progress_read;

use memory::MemoryBackend;
use timeline::Timeline;

const UNCONFIGURED_LANE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

type WrapBackend = Arc<dyn Fn(Backend) -> Backend + Send + Sync>;
type WrapLedger = Arc<dyn Fn(Arc<dyn Ledger>) -> Arc<dyn Ledger> + Send + Sync>;

#[derive(Default)]
pub struct Testkit {
    builder: EngineBuilder,
    config: EngineConfig,
    wrap_backend: Option<WrapBackend>,
    wrap_ledger: Option<WrapLedger>,
    pod: OnceLock<Arc<KitPod>>,
}

pub struct PlannedTasks {
    plan: Plan,
}

struct KitPod {
    consumers: Vec<EventConsumer>,
    engine: Engine,
    backend: Backend,
    memory: MemoryBackend,
    timeline: Arc<Timeline>,
}

impl Testkit {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn module(mut self, register: impl FnOnce(&mut Module)) -> Self {
        self.builder = self.builder.module(register);
        self
    }

    pub fn observer<O: Observer>(mut self, observer: O) -> Self {
        self.builder = self.builder.observer(observer);
        self
    }

    pub fn timer(mut self, timer: &str, config: TimerConfig) -> Self {
        self.config = self.config.with_timer(timer, config);
        self
    }

    pub fn lane<W: Worker>(mut self, lane: Lane, config: LaneConfig) -> Self {
        self.config = self.config.with_lane(LaneId::new(W::NAME, lane), config);
        self
    }

    pub fn pool(mut self, name: &str, config: PoolConfig) -> Self {
        self.config = self.config.with_pool(name, config);
        self
    }

    pub fn wrap_backend(
        mut self,
        wrap: impl Fn(Backend) -> Backend + Send + Sync + 'static,
    ) -> Self {
        self.wrap_backend = Some(Arc::new(wrap));
        self
    }

    pub fn wrap_ledger(
        mut self,
        wrap: impl Fn(Arc<dyn Ledger>) -> Arc<dyn Ledger> + Send + Sync + 'static,
    ) -> Self {
        self.wrap_ledger = Some(Arc::new(wrap));
        self
    }

    pub async fn plan<P: Planner>(&self, fired: Fired) -> PlannedTasks {
        let planner = self.get_or_start_pod().find_planner(P::NAME);
        match planner.plan(fired).await {
            Ok(plan) => PlannedTasks { plan },
            Err(error) => panic!("the planner {} failed: {error}", P::NAME),
        }
    }

    pub async fn fire<P: Planner>(&self, fired: Fired) {
        if let Err(error) = self.try_fire::<P>(fired).await {
            panic!("the planner {} failed: {error}", P::NAME);
        }
    }

    pub async fn try_fire<P: Planner>(&self, fired: Fired) -> Result<(), PlanError> {
        self.get_or_start_pod().fire(P::NAME, fired).await?;
        Ok(())
    }

    pub async fn campaign<P: Planner>(&self, tag: &str) {
        if let Err(error) = self.get_or_start_pod().run_campaign(P::NAME, tag).await {
            panic!("the campaign {tag} of {} failed: {error}", P::NAME);
        }
    }

    pub async fn reconcile<R: Reconciler>(&self) {
        let pod = Arc::clone(self.get_or_start_pod());
        let Some(reconciler) = pod.engine.registry.find_reconciler(R::NAME).cloned() else {
            panic!("no module registered the reconciler {}", R::NAME);
        };
        let ctx = ReconcileContext::new(pod);
        if let Err(error) = reconciler.reconcile(&ctx).await {
            panic!("the reconciler {} failed: {error}", R::NAME);
        }
    }

    pub async fn run_until_idle(&self) {
        if Handle::current().runtime_flavor() != RuntimeFlavor::CurrentThread {
            panic!(
                "the testkit keeps a fixed order of events only on a current-thread runtime, so use #[tokio::test(start_paused = true)]"
            );
        }
        self.get_or_start_pod().run_until_idle().await;
    }

    pub fn backend(&self) -> Backend {
        self.get_or_start_pod().backend.clone()
    }

    pub fn count_progress_entries(&self) -> usize {
        self.get_or_start_pod().memory.count_progress_entries()
    }

    pub fn wipe(&self) {
        self.get_or_start_pod().memory.wipe();
    }

    pub async fn publish_events<T: Serialize>(&self, subject: &str, payloads: &[T]) {
        self.get_or_start_pod()
            .publish_events(subject, payloads)
            .await;
    }

    pub fn timeline(&self) -> Vec<String> {
        self.get_or_start_pod().timeline.list_lines()
    }

    pub fn last_job<W: Worker>(&self, tenant: &Tenant, key: &Key) -> Option<JobSummary> {
        let ledger = self.get_or_start_pod().memory.ledger();
        ledger.read_last_job(tenant, W::NAME, key)
    }

    pub fn find_tasks<W: Worker>(&self) -> Vec<TaskSummary> {
        self.get_or_start_pod().memory.ledger().find_tasks(W::NAME)
    }

    fn get_or_start_pod(&self) -> &Arc<KitPod> {
        self.pod.get_or_init(|| {
            let timeline = Arc::new(Timeline::default());
            let observer = Arc::clone(&timeline);
            let builder = self
                .builder
                .clone()
                .config(EngineConfig {
                    planner: true,
                    ..self.config.clone()
                })
                .observer(observer);
            let memory = MemoryBackend::default();
            let backend = match &self.wrap_backend {
                Some(wrap) => wrap(memory.backend()),
                None => memory.backend(),
            };
            let ledger: Arc<dyn Ledger> = memory.ledger();
            let ledger = match &self.wrap_ledger {
                Some(wrap) => wrap(ledger),
                None => ledger,
            };
            let unconfigured = LaneConfig::new(NonZeroU32::MIN, UNCONFIGURED_LANE_TIMEOUT);
            let built = builder
                .fill_worker_lanes(&unconfigured)
                .ledger(ledger)
                .holder(HolderId::new("testkit"))
                .build(backend.clone());
            let engine = match built {
                Ok(engine) => engine,
                Err(error) => panic!("the testkit engine failed to build: {error}"),
            };
            let serving = engine.clone();
            tokio::spawn(async move { serving.serve().await });

            Arc::new(KitPod {
                consumers: list_event_sources(&engine.registry)
                    .into_iter()
                    .map(|source| source.consumer)
                    .collect(),
                engine,
                backend,
                memory,
                timeline,
            })
        })
    }
}

impl KitPod {
    fn find_planner(&self, name: &str) -> Arc<dyn ErasedPlanner> {
        match self.engine.registry.find_planner(name) {
            Some(planner) => Arc::clone(planner),
            None => panic!("no module registered the planner {name}"),
        }
    }

    async fn fire(&self, planner: &str, fired: Fired) -> Result<Option<String>, PlanError> {
        let planner = self.find_planner(planner);
        self.engine.fire_planner(planner.as_ref(), fired).await
    }

    async fn run_campaign(&self, planner: &str, tag: &str) -> Result<(), PlanError> {
        let mut cursor = None;
        loop {
            let sweep = Fired::Sweep {
                cursor,
                tag: tag.to_owned(),
            };
            cursor = self.fire(planner, sweep).await?;
            if cursor.is_none() {
                return Ok(());
            }
        }
    }

    async fn run_until_idle(&self) {
        loop {
            let timeline_changed = self.timeline.changed.notified();
            let events_changed = self.memory.events().changed();
            if self.is_idle() {
                return;
            }
            tokio::select! {
                () = timeline_changed => {}
                () = events_changed => {}
            }
        }
    }

    fn is_idle(&self) -> bool {
        self.memory.events().is_idle(&self.consumers)
            && self.memory.is_idle()
            && !self.timeline.has_open_runs()
    }

    async fn publish_events<T: Serialize>(&self, subject: &str, payloads: &[T]) {
        for payload in payloads {
            let payload = match serde_json::to_vec(payload) {
                Ok(payload) => payload,
                Err(error) => panic!("an event for {subject} does not encode: {error}"),
            };
            let event = StreamEvent {
                subject: subject.to_owned(),
                payload,
                lane: None,
            };
            if let Err(error) = self.memory.events().publish(event).await {
                panic!("the event stream refused an event for {subject}: {error}");
            }
        }
    }
}

#[async_trait]
impl ReconcileBackend for KitPod {
    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &'static str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        Ok(self.memory.ledger().read_last_job(tenant, worker, key))
    }

    async fn replan(
        &self,
        planner: &'static str,
        tenant: &Tenant,
        keys: Vec<Key>,
    ) -> anyhow::Result<()> {
        let manual = Fired::Manual {
            tenant: tenant.clone(),
            keys,
        };
        self.fire(planner, manual)
            .await
            .map_err(|error| anyhow!("{error}"))?;
        Ok(())
    }

    async fn campaign(&self, planner: &'static str, tag: &str) -> anyhow::Result<()> {
        self.run_campaign(planner, tag)
            .await
            .map_err(|error| anyhow!("{error}"))
    }
}

impl PlannedTasks {
    pub fn lane_of<W: Worker>(&self) -> Option<Lane> {
        self.plan
            .tasks
            .iter()
            .find(|task| task.input.worker == W::NAME)
            .map(|task| task.lane.clone())
    }

    pub fn inputs<W: Worker>(&self) -> Vec<W::Input> {
        self.plan
            .tasks
            .iter()
            .filter(|task| task.input.worker == W::NAME)
            .map(|task| match serde_json::from_slice(&task.input.bytes) {
                Ok(input) => input,
                Err(error) => panic!("a planned input of {} does not decode: {error}", W::NAME),
            })
            .collect()
    }

    pub fn next_page(&self) -> Option<&str> {
        self.plan.next_page.as_deref()
    }
}
