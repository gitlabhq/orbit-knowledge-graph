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
use indexing_engine_next::backend::DeadLetter;
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::testkit::InterceptQueue;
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

#[derive(Clone, Default)]
struct LongRun {
    finished: Arc<AtomicUsize>,
}

#[derive(Clone, Default)]
struct AfterLongRun {
    outputs: Arc<Mutex<usize>>,
}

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
        self.finished.fetch_add(1, Ordering::SeqCst);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_longer_than_the_ack_wait_is_delivered_once() {
    let (client, _container) = connect_to_empty_nats().await;
    let worker = LongRun::default();
    let finished = Arc::clone(&worker.finished);
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");
    let deliveries = Arc::new(AtomicUsize::new(0));
    let queue = InterceptQueue::new(Arc::clone(&backend.queue)).on_pull({
        let deliveries = Arc::clone(&deliveries);
        move |lane, max, inner| {
            let deliveries = Arc::clone(&deliveries);
            async move {
                let pulled = inner.pull(&lane, max).await?;
                deliveries.fetch_add(pulled.len(), Ordering::SeqCst);
                Ok(pulled)
            }
        }
    });
    let engine = build_engine_builder(worker, false, |_module| {})
        .build(backend.with_queue(Arc::new(queue)))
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
    wait_until_finished(&finished).await;
    shutdown.notify_one();
    let _ = serving.await;

    assert_eq!(
        deliveries.load(Ordering::SeqCst),
        1,
        "the run renews its NATS delivery before the ack wait ends"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_done_trigger_fires_its_planner_on_nats() {
    let (client, _container) = connect_to_empty_nats().await;
    let planner = AfterLongRun::default();
    let outputs = Arc::clone(&planner.outputs);
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");
    let engine = build_engine_builder(LongRun::default(), true, move |module| {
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

    let planner = LongLingerNatsPlanner::default();
    let payloads = Arc::clone(&planner.payloads);
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");
    let engine = build_engine_builder(LongRun::default(), true, move |module| {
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

trait NatsWorkerSlot: Send + Sync + 'static {
    const NAME: &'static str;
}

struct NatsSlotOne;
struct NatsSlotTwo;

impl NatsWorkerSlot for NatsSlotOne {
    const NAME: &'static str = "serve.pool_one";
}

impl NatsWorkerSlot for NatsSlotTwo {
    const NAME: &'static str = "serve.pool_two";
}

struct NatsPoolWorker<S> {
    probe: Arc<NatsPoolProbe>,
    slot: std::marker::PhantomData<fn() -> S>,
}

impl<S> NatsPoolWorker<S> {
    fn new(probe: &Arc<NatsPoolProbe>) -> Self {
        Self {
            probe: Arc::clone(probe),
            slot: std::marker::PhantomData,
        }
    }
}

#[async_trait]
impl<S: NatsWorkerSlot> Worker for NatsPoolWorker<S> {
    const NAME: &'static str = S::NAME;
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

fn build_nats_pool_engine<S: NatsWorkerSlot>(
    backend: indexing_engine_next::backend::Backend,
    pool: PoolConfig,
    probe: &Arc<NatsPoolProbe>,
) -> Engine {
    let config = EngineConfig::default()
        .with_lane(
            LaneId::new(S::NAME, Lane::DEFAULT),
            LaneConfig::new(NonZeroU32::MIN, Duration::from_secs(60)),
        )
        .with_pool("storage", pool);
    Engine::builder()
        .config(config)
        .module(|module| {
            module
                .worker(NatsPoolWorker::<S>::new(probe))
                .pool("storage");
        })
        .build(backend)
        .expect("engine builds")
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
    let engine_a = build_nats_pool_engine::<NatsSlotOne>(backend_a, pool.clone(), &probe);
    let engine_b = build_nats_pool_engine::<NatsSlotTwo>(backend_b, pool, &probe);

    engine_a
        .submit::<NatsPoolWorker<NatsSlotOne>>(Tenant::new("serve"), 1)
        .await
        .expect("submit 1");
    engine_b
        .submit::<NatsPoolWorker<NatsSlotTwo>>(Tenant::new("serve"), 2)
        .await
        .expect("submit 2");

    let stop = Arc::new(Notify::new());
    let serve_a = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine_a.serve(stop.notified()).await }
    });
    let serve_b = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine_b.serve(stop.notified()).await }
    });

    for _ in 0..100 {
        if probe.completed.load(Ordering::SeqCst) == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    stop.notify_waiters();
    let _ = tokio::join!(serve_a, serve_b);

    assert_eq!(probe.completed.load(Ordering::SeqCst), 2);
    assert_eq!(
        probe.max_active.load(Ordering::SeqCst),
        1,
        "two engines on NATS must serialize on the same cluster pool key"
    );
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
struct BadInput {
    id: u64,
}

#[derive(Clone)]
struct PermanentFailWorker;

#[async_trait]
impl Worker for PermanentFailWorker {
    const NAME: &'static str = "serve.permanent";
    type Access = Shared;
    type Input = BadInput;
    type Output = ();

    fn key(input: &BadInput) -> Key {
        Key::new("bad", input.id)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Shared>,
        input: BadInput,
    ) -> Result<Outcome<()>, TaskError> {
        Err(TaskError::permanent(anyhow::anyhow!(
            "cannot process {}",
            input.id
        )))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permanent_failure_publishes_its_dead_letter_on_nats_and_acks_the_task() {
    let (client, _container) = connect_to_empty_nats().await;
    let jetstream = jetstream::new(client.clone());
    let backend = open_backend(client, SETTINGS)
        .await
        .expect("the pod opens the NATS resources");
    let lane = LaneId::new(PermanentFailWorker::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(2).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
    let engine = Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(PermanentFailWorker);
        })
        .build(backend)
        .expect("the engine builds on NATS");

    engine
        .submit::<PermanentFailWorker>(Tenant::new("serve"), BadInput { id: 99 })
        .await
        .expect("the submit reaches NATS");
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let engine = engine.clone();
        let shutdown = Arc::clone(&shutdown);
        async move { engine.serve(shutdown.notified()).await }
    });

    let mut dlq = jetstream
        .get_stream("ORBIT_ENGINE_DEAD_LETTERS")
        .await
        .expect("the dead-letter stream exists");
    for _ in 0..100 {
        let info = dlq
            .info()
            .await
            .expect("NATS describes the dead-letter stream");
        if info.state.messages >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    shutdown.notify_one();
    let _ = serving.await;

    let raw = dlq
        .get_raw_message(1)
        .await
        .expect("the dead-letter stream holds the failed task");
    assert_eq!(
        raw.subject.as_str(),
        "orbit.engine.dlq.serve.permanent.default"
    );
    let decoded: DeadLetter =
        serde_json::from_slice(&raw.payload).expect("the dead letter decodes");
    assert_eq!(decoded.worker, PermanentFailWorker::NAME);
    assert_eq!(decoded.lane, Lane::DEFAULT);
    assert_eq!(decoded.tenant, Tenant::new("serve"));
    assert_eq!(decoded.key, Key::new("bad", 99));
    assert_eq!(decoded.attempts, 1);
    assert_eq!(decoded.class, "permanent");
    assert_eq!(decoded.reason, "cannot process 99");
    let input: BadInput = serde_json::from_slice(&decoded.input).expect("the input decodes");
    assert_eq!(input, BadInput { id: 99 });

    let mut tasks = jetstream
        .get_stream("ORBIT_ENGINE_TASKS")
        .await
        .expect("the task stream exists");
    let tasks_info = tasks.info().await.expect("NATS describes the task stream");
    assert_eq!(tasks_info.state.messages, 0);
}

fn build_engine_builder(
    worker: LongRun,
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
    Engine::builder().config(config).module(|module| {
        module.worker(worker);
        register(module);
    })
}

async fn wait_until_finished(finished: &AtomicUsize) {
    for _ in 0..100 {
        if finished.load(Ordering::SeqCst) >= 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the long run did not finish");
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
