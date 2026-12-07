use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::server::connect_to_empty_nats;
use indexing_engine_next::event::{EngineEvent, Observer, TaskStep};
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::{
    BuildError, Engine, EngineBuilder, EngineConfig, Exclusive, Fired, Key, Lane, LaneConfig,
    LaneId, Module, NonZeroDuration, Outcome, PlanContext, PlanError, Planner, TaskContext,
    TaskError, Tenant, Trigger, Worker,
};

const SETTINGS: NatsSettings = NatsSettings {
    replicas: 1,
    ack_wait: NonZeroDuration::from_secs(1),
    idle_poll: NonZeroDuration::from_millis(50),
    fetch_expires: NonZeroDuration::from_millis(200),
    stream_check: NonZeroDuration::from_millis(200),
};

#[derive(Serialize, Deserialize)]
struct LongInput;

#[derive(Clone)]
struct LongRun;

#[derive(Default)]
struct AfterLongRun;

#[derive(Clone, Default)]
struct TaskSteps(Arc<Mutex<Vec<TaskStep>>>);

#[async_trait]
impl Worker for LongRun {
    const NAME: &'static str = "serve.long";
    type Access = Exclusive;
    type Input = LongInput;
    type Output = ();

    fn key(_input: &LongInput) -> Key {
        Key::new("serve", 1)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Exclusive>,
        _input: LongInput,
    ) -> Result<Outcome<()>, TaskError> {
        tokio::time::sleep(3 * SETTINGS.ack_wait.get()).await;
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Planner for AfterLongRun {
    const NAME: &'static str = "serve.after.long";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::done::<LongRun>()]
    }

    async fn plan(&self, _ctx: &mut PlanContext, _fired: Fired) -> Result<(), PlanError> {
        Ok(())
    }
}

impl Observer for TaskSteps {
    fn observe(&self, event: &EngineEvent) {
        if let EngineEvent::Task(task) = event {
            self.0.lock().push(task.step.clone());
        }
    }
}

impl TaskSteps {
    fn count_delivered(&self) -> usize {
        let steps = self.0.lock();
        steps
            .iter()
            .filter(|step| matches!(step, TaskStep::Delivered))
            .count()
    }

    fn has_finished(&self) -> bool {
        let steps = self.0.lock();
        steps
            .iter()
            .any(|step| matches!(step, TaskStep::Finished { .. }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_longer_than_the_ack_wait_is_delivered_once() {
    let (client, _container) = connect_to_empty_nats().await;
    let steps = TaskSteps::default();
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");
    let engine = build_engine_builder(steps.clone(), |_module| {})
        .build(backend)
        .expect("the engine builds on NATS");

    engine
        .submit::<LongRun>(Tenant::new("serve"), LongInput)
        .await
        .expect("the submit reaches NATS");
    let serving = tokio::spawn({
        let engine = engine.clone();
        async move { engine.serve(std::future::pending()).await }
    });
    wait_until_finished(&steps).await;
    serving.abort();

    assert_eq!(
        steps.count_delivered(),
        1,
        "the run renews its NATS delivery before the ack wait ends"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_engine_whose_planner_fires_on_events_does_not_build_on_nats() {
    let (client, _container) = connect_to_empty_nats().await;
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");

    let built = build_engine_builder(TaskSteps::default(), |module| {
        module.planner(AfterLongRun);
    })
    .build(backend);

    assert_eq!(
        built.err(),
        Some(BuildError::NoEventStream {
            planner: "serve.after.long"
        })
    );
}

fn build_engine_builder(steps: TaskSteps, register: fn(&mut Module)) -> EngineBuilder {
    let lane = LaneId::new(LongRun::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
    Engine::builder()
        .config(config)
        .observer(steps)
        .module(|module| {
            module.worker(LongRun);
            register(module);
        })
}

async fn wait_until_finished(steps: &TaskSteps) {
    for _ in 0..100 {
        if steps.has_finished() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the long run did not finish: {:?}", steps.0.lock());
}
