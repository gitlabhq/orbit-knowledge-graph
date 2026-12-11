mod conformance;
pub mod events;
mod ledger;
pub mod memory;
mod port_faults;

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::watch;

use crate::api::config::LaneConfig;
use crate::api::lane::Lane;
use crate::api::payload::{Key, Tenant};
use crate::api::planner::{Plan, PlanError, Planner};
use crate::api::reconciler::{JobSummary, ReconcileHost};
use crate::api::trigger::{Fired, StreamEvent};
use crate::api::worker::Worker;
use crate::engine::{
    Engine, EngineBuilder, ErasedPlanner, Timeline, TriggerKind, list_event_sources,
};
use crate::ports::Backend;
use crate::ports::dead_letter::DeadLetter;
use crate::ports::events::{EventConsumer, EventStream};
use crate::ports::ledger::Ledger;
use crate::protocol::lease::HolderId;

pub use ledger::{MemoryLedger, TaskSummary};
pub use port_faults::{
    InterceptLedger, InterceptQueue, InterceptStore, fail_every_nth_progress_read,
};

use memory::MemoryBackend;

const UNCONFIGURED_LANE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

pub struct Testkit {
    pod: Arc<KitPod>,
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
    stop: watch::Sender<bool>,
}

impl Drop for KitPod {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

impl Testkit {
    pub fn start(builder: EngineBuilder) -> Self {
        let memory = MemoryBackend::default();
        let backend = memory.backend();
        Self::start_on(builder, memory, backend)
    }

    pub fn start_on(builder: EngineBuilder, memory: MemoryBackend, backend: Backend) -> Self {
        let timeline = Arc::new(Timeline::new(memory.elapsed_clock()));
        let ledger: Arc<dyn Ledger> = memory.ledger();
        let unconfigured = LaneConfig::new(NonZeroU32::MIN, UNCONFIGURED_LANE_TIMEOUT);
        let built = builder
            .run_planners()
            .fill_worker_lanes(&unconfigured)
            .default_ledger(ledger)
            .timeline(Arc::clone(&timeline))
            .holder(HolderId::new("testkit"))
            .build(backend.clone());
        let engine = match built {
            Ok(engine) => engine,
            Err(error) => panic!("the testkit engine failed to build: {error}"),
        };
        let consumers: Vec<EventConsumer> = list_event_sources(&engine.registry)
            .into_iter()
            .map(|source| source.consumer)
            .collect();
        for consumer in &consumers {
            memory.events().register(consumer);
        }
        let (stop, mut stopped) = watch::channel(false);
        let serving = engine.clone();
        tokio::spawn(async move {
            serving
                .serve(async move {
                    let _ = stopped.wait_for(|done| *done).await;
                })
                .await
        });

        let pod = KitPod {
            consumers,
            engine,
            backend,
            memory,
            timeline,
            stop,
        };
        Self { pod: Arc::new(pod) }
    }

    pub async fn plan<P: Planner>(&self, fired: Fired) -> PlannedTasks {
        let planner = self.pod.find_planner(P::NAME);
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
        self.pod.fire(P::NAME, fired).await?;
        Ok(())
    }

    pub async fn campaign<P: Planner>(&self, tag: &str) {
        if let Err(error) = self.pod.engine.campaign(P::NAME, tag).await {
            panic!("the campaign {tag} of {} failed: {error}", P::NAME);
        }
    }

    pub async fn run_until_idle(&self) {
        if Handle::current().runtime_flavor() != RuntimeFlavor::CurrentThread {
            panic!(
                "the testkit keeps a fixed order of events only on a current-thread runtime, so use #[tokio::test(start_paused = true)]"
            );
        }
        self.pod.run_until_idle().await;
    }

    pub fn backend(&self) -> Backend {
        self.pod.backend.clone()
    }

    pub fn count_progress_entries(&self) -> usize {
        self.pod.memory.count_progress_entries()
    }

    pub fn wipe(&self) {
        self.pod.memory.wipe();
    }

    pub async fn publish_events<T: Serialize>(&self, subject: &str, payloads: &[T]) {
        self.pod.publish_events(subject, payloads).await;
    }

    pub fn timeline(&self) -> Vec<String> {
        self.pod.timeline.list_lines()
    }

    pub fn last_job<W: Worker>(&self, tenant: &Tenant, key: &Key) -> Option<JobSummary> {
        let ledger = self.pod.memory.ledger();
        ledger.read_last_job(tenant, W::NAME, key)
    }

    pub fn find_tasks<W: Worker>(&self) -> Vec<TaskSummary> {
        self.pod.memory.ledger().find_tasks(W::NAME)
    }

    pub fn find_dead_letters<W: Worker>(&self) -> Vec<DeadLetter> {
        self.pod
            .memory
            .list_dead_letters()
            .into_iter()
            .filter(|letter| letter.worker == W::NAME)
            .collect()
    }

    pub fn list_dead_letters(&self) -> Vec<DeadLetter> {
        self.pod.memory.list_dead_letters()
    }
}

impl KitPod {
    fn find_planner(&self, name: &str) -> Arc<dyn ErasedPlanner> {
        match self.engine.registry.find_planner(name) {
            Some(planner) => Arc::clone(planner),
            None => panic!("no module registered the planner {name}"),
        }
    }

    async fn fire(&self, name: &'static str, fired: Fired) -> Result<Option<String>, PlanError> {
        let planner = self.find_planner(name);
        let kind = match &fired {
            Fired::Timer(_) => TriggerKind::Timer,
            Fired::Events(batch) if batch.is_done() => TriggerKind::Done,
            Fired::Events(_) => TriggerKind::Stream,
            Fired::Manual { .. } => TriggerKind::Manual,
            Fired::Sweep { .. } => TriggerKind::Sweep,
        };
        let report = self
            .engine
            .fire_planner(name, planner.as_ref(), fired, kind)
            .await?;
        Ok(report.next_page)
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
