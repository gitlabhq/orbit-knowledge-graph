use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_nats::jetstream::{self, stream};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::server::connect_to_empty_nats;
use indexing_engine_next::event::{EngineEvent, Observer, TaskStep};
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::{
    ClusterPoolConfig, Engine, EngineBuilder, EngineConfig, Exclusive, Fired, Key, Lane,
    LaneConfig, LaneId, Module, NonZeroDuration, Outcome, PlanContext, PlanError, Planner,
    PoolConfig, Shared, TaskContext, TaskError, Tenant, Trigger, Worker,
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

#[derive(Clone, Default)]
struct AfterLongRun {
    outputs: Arc<Mutex<usize>>,
}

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

    async fn plan(&self, _ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        if let Fired::Events(batch) = fired {
            *self.outputs.lock() += batch.outputs::<LongRun>()?.len();
        }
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
    let engine = build_engine_builder(steps.clone(), false, |_module| {})
        .build(backend)
        .expect("the engine builds on NATS");

    engine
        .submit::<LongRun>(Tenant::new("serve"), LongInput)
        .await
        .expect("the submit reaches NATS");
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let engine = engine.clone();
        let shutdown = Arc::clone(&shutdown);
        async move { engine.serve(shutdown.notified()).await }
    });
    wait_until_finished(&steps).await;
    shutdown.notify_one();
    let _ = serving.await;

    assert_eq!(
        steps.count_delivered(),
        1,
        "the run renews its NATS delivery before the ack wait ends"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_done_trigger_fires_its_planner_on_nats() {
    let (client, _container) = connect_to_empty_nats().await;
    let steps = TaskSteps::default();
    let planner = AfterLongRun::default();
    let outputs = Arc::clone(&planner.outputs);
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");
    let engine = build_engine_builder(steps.clone(), true, move |module| {
        module.planner(planner);
    })
    .build(backend)
    .expect("the engine builds on NATS");

    engine
        .submit::<LongRun>(Tenant::new("serve"), LongInput)
        .await
        .expect("the submit reaches NATS");
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let engine = engine.clone();
        let shutdown = Arc::clone(&shutdown);
        async move { engine.serve(shutdown.notified()).await }
    });
    wait_until_outputs(&outputs).await;
    shutdown.notify_one();
    let _ = serving.await;

    assert_eq!(*outputs.lock(), 1);
}

#[derive(Clone, Default)]
struct LongLingerNatsPlanner {
    payloads: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[async_trait]
impl Planner for LongLingerNatsPlanner {
    const NAME: &'static str = "serve.long.linger";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["siphon.linger"],
            batch: 10,
            linger: Duration::from_millis(2500),
        }]
    }

    async fn plan(&self, _ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        if let Fired::Events(batch) = fired {
            self.payloads
                .lock()
                .extend(batch.payloads().map(<[u8]>::to_vec));
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_linger_longer_than_the_ack_wait_delivers_each_event_once_on_nats() {
    let (client, _container) = connect_to_empty_nats().await;
    let jetstream = jetstream::new(client.clone());
    jetstream
        .create_stream(stream::Config {
            name: "SIPHON_LINGER".to_owned(),
            subjects: vec!["siphon.linger".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the foreign stream is created");

    let steps = TaskSteps::default();
    let planner = LongLingerNatsPlanner::default();
    let payloads = Arc::clone(&planner.payloads);
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");
    let engine = build_engine_builder(steps, true, move |module| {
        module.planner(planner);
    })
    .build(backend)
    .expect("the engine builds on NATS");

    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let engine = engine.clone();
        let shutdown = Arc::clone(&shutdown);
        async move { engine.serve(shutdown.notified()).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    jetstream
        .publish("siphon.linger", "only-once".into())
        .await
        .expect("publish starts")
        .await
        .expect("NATS stores the event");

    for _ in 0..80 {
        if !payloads.lock().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    shutdown.notify_one();
    let _ = serving.await;

    assert_eq!(*payloads.lock(), [b"only-once".to_vec()]);
}

#[derive(Default)]
struct NatsPoolProbe {
    active: AtomicUsize,
    max_active: AtomicUsize,
    completed: AtomicUsize,
}

impl NatsPoolProbe {
    fn enter(&self) {
        let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(current, Ordering::SeqCst);
    }

    fn exit(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
        self.completed.fetch_add(1, Ordering::SeqCst);
    }
}

struct NatsPoolWorker<const ID: u8> {
    probe: Arc<NatsPoolProbe>,
}

#[async_trait]
impl Worker for NatsPoolWorker<1> {
    const NAME: &'static str = "serve.pool_one";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        Key::new("serve_pool", *input)
    }

    async fn run(&self, ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        let _permit = ctx.pool("storage").key("shard-1").await?;
        self.probe.enter();
        tokio::time::sleep(Duration::from_millis(600)).await;
        self.probe.exit();
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Worker for NatsPoolWorker<2> {
    const NAME: &'static str = "serve.pool_two";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        Key::new("serve_pool", *input)
    }

    async fn run(&self, ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        let _permit = ctx.pool("storage").key("shard-1").await?;
        self.probe.enter();
        tokio::time::sleep(Duration::from_millis(600)).await;
        self.probe.exit();
        Ok(Outcome::done(()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_engines_sharing_a_cluster_pool_serialize_on_nats() {
    let (client, _container) = connect_to_empty_nats().await;
    let backend_a = open_backend(client.clone(), SETTINGS)
        .await
        .expect("engine a opens NATS resources");
    let backend_b = open_backend(client, SETTINGS)
        .await
        .expect("engine b opens NATS resources");

    let probe = Arc::new(NatsPoolProbe::default());
    let pool = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: NonZeroU32::MIN,
        unknown_key: NonZeroU32::MIN,
        max_wait: Duration::from_secs(5),
    });

    let config_a = EngineConfig::default()
        .with_lane(
            LaneId::new(NatsPoolWorker::<1>::NAME, Lane::DEFAULT),
            LaneConfig::new(NonZeroU32::MIN, Duration::from_secs(60)),
        )
        .with_pool("storage", pool.clone());
    let engine_a = Engine::builder()
        .config(config_a)
        .module(|module| {
            module
                .worker(NatsPoolWorker::<1> {
                    probe: Arc::clone(&probe),
                })
                .pool("storage");
        })
        .build(backend_a)
        .expect("engine a builds");

    let config_b = EngineConfig::default()
        .with_lane(
            LaneId::new(NatsPoolWorker::<2>::NAME, Lane::DEFAULT),
            LaneConfig::new(NonZeroU32::MIN, Duration::from_secs(60)),
        )
        .with_pool("storage", pool);
    let engine_b = Engine::builder()
        .config(config_b)
        .module(|module| {
            module
                .worker(NatsPoolWorker::<2> {
                    probe: Arc::clone(&probe),
                })
                .pool("storage");
        })
        .build(backend_b)
        .expect("engine b builds");

    engine_a
        .submit::<NatsPoolWorker<1>>(Tenant::new("serve"), 1)
        .await
        .expect("submit 1");
    engine_b
        .submit::<NatsPoolWorker<2>>(Tenant::new("serve"), 2)
        .await
        .expect("submit 2");

    let stop_a = Arc::new(Notify::new());
    let stop_b = Arc::new(Notify::new());
    let serve_a = tokio::spawn({
        let stop = Arc::clone(&stop_a);
        async move { engine_a.serve(stop.notified()).await }
    });
    let serve_b = tokio::spawn({
        let stop = Arc::clone(&stop_b);
        async move { engine_b.serve(stop.notified()).await }
    });

    for _ in 0..100 {
        if probe.completed.load(Ordering::SeqCst) == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    stop_a.notify_one();
    stop_b.notify_one();
    let _ = serve_a.await;
    let _ = serve_b.await;

    assert_eq!(probe.completed.load(Ordering::SeqCst), 2);
    assert_eq!(
        probe.max_active.load(Ordering::SeqCst),
        1,
        "two engines on NATS must serialize on the same cluster pool key"
    );
}

fn build_engine_builder(
    steps: TaskSteps,
    planner: bool,
    register: impl FnOnce(&mut Module),
) -> EngineBuilder {
    let lane = LaneId::new(LongRun::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN);
    let config = EngineConfig {
        planner,
        ..EngineConfig::default()
    }
    .with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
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

async fn wait_until_outputs(outputs: &Mutex<usize>) {
    for _ in 0..100 {
        if *outputs.lock() >= 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the done trigger did not fire");
}
