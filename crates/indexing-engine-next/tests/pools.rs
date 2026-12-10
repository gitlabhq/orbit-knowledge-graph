mod support;

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use indexing_engine_next::backend::{
    Backend, DeleteOutcome, PoolPermitKey, Revision, Versioned, VersionedStore, WriteOutcome,
};
use indexing_engine_next::event::{EngineEvent, Observer, PoolStep};
use indexing_engine_next::lease::{Fence, HeldLease, HolderId, Lease};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{ClusterPoolConfig, Lane, LaneConfig, Permit, PoolConfig};
use indexing_engine_next::{Engine, EngineConfig, LaneId, Worker};
use support::{MINUTE, Run, SECOND, TestPlanner, TestWorker, events, nonzero, task_key, tenant};
use tokio::sync::Notify;

fn two_slots_and_parse_pool(pool: PoolConfig) -> EngineConfig {
    let two_slots = LaneConfig::new(nonzero(2), 10 * MINUTE);
    EngineConfig::default()
        .with_lane(LaneId::new(TestWorker::NAME, Lane::DEFAULT), two_slots)
        .with_pool("parse", pool)
}

fn test_flow_with_parse_pool(worker: TestWorker, config: EngineConfig) -> Testkit {
    Testkit::start(Engine::builder().config(config).module(|engine| {
        engine
            .worker(worker)
            .planner(TestPlanner::default())
            .pool("parse");
    }))
}

#[tokio::test(start_paused = true)]
async fn a_pod_pool_lets_only_its_size_of_tasks_hold_it_at_once() {
    let worker = TestWorker::default()
        .runs(1, [Run::HoldPool("parse", 10 * SECOND)])
        .runs(2, [Run::HoldPool("parse", 10 * SECOND)]);
    let kit = test_flow_with_parse_pool(
        worker,
        two_slots_and_parse_pool(PoolConfig::Local(nonzero(1))),
    );

    kit.fire::<TestPlanner>(events([1, 2])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:2 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:2 started attempt 1",
            "10s test.worker/default task:1 done",
            "20s test.worker/default task:2 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_task_that_waits_past_the_max_wait_of_a_cluster_pool_defers_and_uses_no_attempt() {
    let pool = cluster_pool(10 * SECOND);
    let worker = TestWorker::default()
        .runs(1, [Run::HoldPool("parse", MINUTE)])
        .runs(2, [Run::HoldPool("parse", SECOND)]);
    let kit = test_flow_with_parse_pool(worker, two_slots_and_parse_pool(pool));

    kit.fire::<TestPlanner>(events([1, 2])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:2 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:2 started attempt 1",
            "10s test.worker/default task:2 deferred, redeliver in 10s",
            "20s test.worker/default task:2 started attempt 1",
            "20s test.worker/default task:2 done",
            "1m test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_pool_that_no_module_registered_is_a_permanent_error() {
    let worker = TestWorker::default().runs(1, [Run::HoldPool("missing", SECOND)]);
    let kit = test_flow_with_parse_pool(worker, EngineConfig::default());

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 permanent, dead-letter as permanent: no module registered the pool missing",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_pool_with_no_size_in_the_config_of_the_pod_is_a_permanent_error() {
    let worker = TestWorker::default().runs(1, [Run::HoldPool("parse", SECOND)]);
    let kit = test_flow_with_parse_pool(worker, EngineConfig::default());

    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 permanent, dead-letter as permanent: the config gives no size to the pool parse",
        ]
    );
}

#[derive(Default)]
struct ConcurrencyProbe {
    active: AtomicUsize,
    max_active: AtomicUsize,
    completed: AtomicUsize,
}

impl ConcurrencyProbe {
    fn enter(&self) {
        let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(now, Ordering::SeqCst);
    }

    fn exit(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
        self.completed.fetch_add(1, Ordering::SeqCst);
    }
}

trait WorkerSlot: Send + Sync + 'static {
    const NAME: &'static str;
}

struct EngineA;
struct EngineB;

impl WorkerSlot for EngineA {
    const NAME: &'static str = "engine_a.worker";
}

impl WorkerSlot for EngineB {
    const NAME: &'static str = "engine_b.worker";
}

struct SharedPoolWorker<S> {
    key: Option<&'static str>,
    hold_for: Duration,
    probe: Arc<ConcurrencyProbe>,
    slot: PhantomData<fn() -> S>,
}

impl<S> SharedPoolWorker<S> {
    fn new(key: Option<&'static str>, hold_for: Duration, probe: &Arc<ConcurrencyProbe>) -> Self {
        Self {
            key,
            hold_for,
            probe: Arc::clone(probe),
            slot: PhantomData,
        }
    }
}

#[async_trait]
impl<S: WorkerSlot> Worker for SharedPoolWorker<S> {
    const NAME: &'static str = S::NAME;
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        task_key(*input)
    }

    async fn run(&self, ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        let request = match self.key {
            Some(key) => ctx.pool("storage").key(key),
            None => ctx.pool("storage"),
        };
        let _permit = request.await?;
        self.probe.enter();
        tokio::time::sleep(self.hold_for).await;
        self.probe.exit();
        Ok(Outcome::done(()))
    }
}

fn cluster_pool(max_wait: Duration) -> PoolConfig {
    PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(1),
        unknown_key: nonzero(1),
        max_wait,
    })
}

fn build_shared_engine<S: WorkerSlot>(
    backend: Backend,
    pool: PoolConfig,
    worker: SharedPoolWorker<S>,
) -> Engine {
    let config = EngineConfig::default()
        .with_lane(
            LaneId::new(S::NAME, Lane::DEFAULT),
            LaneConfig::new(nonzero(1), 10 * MINUTE),
        )
        .with_pool("storage", pool);
    Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(worker).pool("storage");
        })
        .build(backend)
        .expect("engine builds")
}

async fn wait_for_completions(memory: &MemoryBackend, probe: &ConcurrencyProbe, expected: usize) {
    for _ in 0..1000 {
        if probe.completed.load(Ordering::SeqCst) == expected && memory.is_idle() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn run_pair(
    key_a: Option<&'static str>,
    key_b: Option<&'static str>,
    hold_a: Duration,
    hold_b: Duration,
    max_wait: Duration,
    delay_b: Duration,
) -> (usize, usize, Duration, MemoryBackend) {
    let memory = MemoryBackend::default();
    let probe = Arc::new(ConcurrencyProbe::default());
    let pool = cluster_pool(max_wait);
    let engine_a = build_shared_engine(
        memory.backend(),
        pool.clone(),
        SharedPoolWorker::<EngineA>::new(key_a, hold_a, &probe),
    );
    let engine_b = build_shared_engine(
        memory.backend(),
        pool,
        SharedPoolWorker::<EngineB>::new(key_b, hold_b, &probe),
    );

    engine_a
        .submit::<SharedPoolWorker<EngineA>>(tenant(), 1)
        .await
        .expect("submit a");
    if delay_b.is_zero() {
        engine_b
            .submit::<SharedPoolWorker<EngineB>>(tenant(), 2)
            .await
            .expect("submit b");
    }

    let started = memory.backend().clock.now().await;
    let stop = Arc::new(Notify::new());
    let serve_a = tokio::spawn({
        let engine = engine_a.clone();
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });
    let serve_b = tokio::spawn({
        let engine = engine_b.clone();
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    if !delay_b.is_zero() {
        tokio::time::sleep(delay_b).await;
        engine_b
            .submit::<SharedPoolWorker<EngineB>>(tenant(), 2)
            .await
            .expect("submit delayed b");
    }

    wait_for_completions(&memory, &probe, 2).await;
    let elapsed = memory
        .backend()
        .clock
        .now()
        .await
        .duration_since(started)
        .unwrap_or_default();
    stop.notify_waiters();
    let _ = tokio::join!(serve_a, serve_b);
    (
        probe.completed.load(Ordering::SeqCst),
        probe.max_active.load(Ordering::SeqCst),
        elapsed,
        memory,
    )
}

#[tokio::test(start_paused = true)]
async fn two_engines_sharing_a_cluster_pool_serialize_on_the_same_key() {
    let (completed, max_active, elapsed, memory) = run_pair(
        Some("shard-1"),
        Some("shard-1"),
        2 * SECOND,
        2 * SECOND,
        5 * SECOND,
        Duration::ZERO,
    )
    .await;

    assert_eq!(completed, 2);
    assert_eq!(max_active, 1);
    assert!(
        elapsed < 10 * SECOND,
        "second engine must acquire immediately on release, not wait for TTL ({elapsed:?})"
    );
    let key = PoolPermitKey {
        pool: "storage".to_owned(),
        key: Some("shard-1".to_owned()),
        seat: 0,
    };
    let entry = memory
        .backend()
        .pool_permits
        .read(&key)
        .await
        .expect("read released seat");
    assert_eq!(
        entry.value, None,
        "released pool seat must be deleted from the state bucket"
    );
}

#[tokio::test(start_paused = true)]
async fn two_engines_sharing_a_cluster_pool_do_not_block_different_keys() {
    let (completed, max_active, ..) = run_pair(
        Some("shard-1"),
        Some("shard-2"),
        2 * SECOND,
        2 * SECOND,
        SECOND,
        Duration::ZERO,
    )
    .await;

    assert_eq!(completed, 2);
    assert_eq!(max_active, 2);
}

#[tokio::test(start_paused = true)]
async fn a_cluster_pool_isolates_unknown_key_from_named_keys() {
    let (completed, max_active, ..) = run_pair(
        Some("unknown"),
        None,
        2 * SECOND,
        2 * SECOND,
        SECOND,
        Duration::ZERO,
    )
    .await;

    assert_eq!(completed, 2);
    assert_eq!(max_active, 2);
}

#[tokio::test(start_paused = true)]
async fn a_long_cluster_pool_hold_renews_its_lease_across_ttl() {
    let rules = MemoryBackend::default().backend().lease_rules;
    let hold_past_ttl = rules.ttl + rules.skew_margin + 30 * SECOND;
    let submit_after_ttl = rules.ttl + rules.skew_margin + 5 * SECOND;

    let (completed, max_active, ..) = run_pair(
        Some("shard-1"),
        Some("shard-1"),
        hold_past_ttl,
        SECOND,
        5 * SECOND,
        submit_after_ttl,
    )
    .await;

    assert_eq!(completed, 2);
    assert_eq!(max_active, 1);
}

#[tokio::test(start_paused = true)]
async fn an_expired_cluster_pool_permit_is_reclaimed_after_a_crash() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let now = backend.clock.now().await;
    let crashed = Lease::Held(HeldLease {
        holder: HolderId::new("crashed-engine"),
        expires_at: now + backend.lease_rules.ttl,
        fence: Fence::default(),
    });
    let key = PoolPermitKey {
        pool: "storage".to_owned(),
        key: Some("shard-1".to_owned()),
        seat: 0,
    };
    backend
        .pool_permits
        .write(&key, Revision(0), &crashed)
        .await
        .expect("seed crashed lease");

    let probe = Arc::new(ConcurrencyProbe::default());
    let min_expiry = backend.lease_rules.ttl + backend.lease_rules.skew_margin;
    let engine = build_shared_engine(
        backend,
        cluster_pool(min_expiry + 5 * SECOND),
        SharedPoolWorker::<EngineA>::new(Some("shard-1"), SECOND, &probe),
    );
    engine
        .submit::<SharedPoolWorker<EngineA>>(tenant(), 1)
        .await
        .expect("submit task");

    let stop = Arc::new(Notify::new());
    let serve = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    let started = memory.backend().clock.now().await;
    wait_for_completions(&memory, &probe, 1).await;
    let elapsed = memory
        .backend()
        .clock
        .now()
        .await
        .duration_since(started)
        .unwrap_or_default();
    stop.notify_one();
    let _ = serve.await;

    assert_eq!(probe.completed.load(Ordering::SeqCst), 1);
    assert!(elapsed >= min_expiry, "reclaimed too early: {elapsed:?}");
}

struct LoseLeaseWorker {
    hold_for: Duration,
    started: Arc<AtomicUsize>,
    completed_first_hold: Arc<AtomicUsize>,
    done: Arc<AtomicUsize>,
}

#[async_trait]
impl Worker for LoseLeaseWorker {
    const NAME: &'static str = "lose_lease.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        task_key(*input)
    }

    async fn run(&self, ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        let attempt = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        let _permit = ctx.pool("storage").key("shard-1").await?;
        if attempt == 1 {
            tokio::time::sleep(self.hold_for).await;
            self.completed_first_hold.fetch_add(1, Ordering::SeqCst);
        }
        self.done.fetch_add(1, Ordering::SeqCst);
        Ok(Outcome::done(()))
    }
}

#[derive(Default)]
struct PoolLostObserver(AtomicUsize);

impl Observer for PoolLostObserver {
    fn observe(&self, event: &EngineEvent) {
        if let EngineEvent::Pool(pool) = event
            && matches!(pool.step, PoolStep::Lost)
        {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_task_is_cancelled_when_its_shared_pool_lease_is_lost() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let rules = backend.lease_rules;
    let started = Arc::new(AtomicUsize::new(0));
    let completed_first_hold = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let lost_events = Arc::new(PoolLostObserver::default());
    let config = EngineConfig::default()
        .with_lane(
            LaneId::new(LoseLeaseWorker::NAME, Lane::DEFAULT),
            LaneConfig::new(nonzero(1), 10 * MINUTE),
        )
        .with_pool("storage", cluster_pool(5 * SECOND));
    let engine = Engine::builder()
        .config(config)
        .observer(Arc::clone(&lost_events))
        .module(|module| {
            module
                .worker(LoseLeaseWorker {
                    hold_for: 2 * rules.ttl,
                    started: Arc::clone(&started),
                    completed_first_hold: Arc::clone(&completed_first_hold),
                    done: Arc::clone(&done),
                })
                .pool("storage");
        })
        .build(backend.clone())
        .expect("engine builds");

    engine
        .submit::<LoseLeaseWorker>(tenant(), 1)
        .await
        .expect("submit task");
    let stop = Arc::new(Notify::new());
    let serve = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    for _ in 0..50 {
        if started.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(started.load(Ordering::SeqCst), 1);

    let key = PoolPermitKey {
        pool: "storage".to_owned(),
        key: Some("shard-1".to_owned()),
        seat: 0,
    };
    let entry = backend.pool_permits.read(&key).await.expect("read lease");
    backend
        .pool_permits
        .write(
            &key,
            entry.revision,
            &Lease::Released {
                fence: Fence::default(),
            },
        )
        .await
        .expect("overwrite lease to simulate loss");

    for _ in 0..500 {
        if done.load(Ordering::SeqCst) == 1 && memory.is_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.notify_one();
    let _ = serve.await;

    assert_eq!(
        completed_first_hold.load(Ordering::SeqCst),
        0,
        "first attempt must be cancelled when its shared pool lease is lost"
    );
    assert_eq!(
        started.load(Ordering::SeqCst),
        2,
        "task should retry after its shared pool lease is lost"
    );
    assert_eq!(done.load(Ordering::SeqCst), 1);
    assert_eq!(lost_events.0.load(Ordering::SeqCst), 1);
}

struct FailNthWriteStore {
    inner: Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    fail_on_write: usize,
    writes: AtomicUsize,
}

#[async_trait]
impl VersionedStore<PoolPermitKey, Lease> for FailNthWriteStore {
    async fn read(&self, key: &PoolPermitKey) -> anyhow::Result<Versioned<Lease>> {
        self.inner.read(key).await
    }

    async fn write(
        &self,
        key: &PoolPermitKey,
        expected: Revision,
        value: &Lease,
    ) -> anyhow::Result<WriteOutcome> {
        let count = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
        if count == self.fail_on_write {
            return Err(anyhow::anyhow!("transient store outage on renewal"));
        }
        self.inner.write(key, expected, value).await
    }

    async fn delete(
        &self,
        key: &PoolPermitKey,
        expected: Revision,
    ) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key, expected).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_shared_pool_permit_survives_a_transient_renewal_error() {
    let memory = MemoryBackend::default();
    let base = memory.backend();
    let rules = base.lease_rules;
    let flaky_store = Arc::new(FailNthWriteStore {
        inner: Arc::clone(&base.pool_permits),
        fail_on_write: 2,
        writes: AtomicUsize::new(0),
    });
    let backend_a = Backend {
        pool_permits: flaky_store.clone(),
        ..base.clone()
    };
    let probe = Arc::new(ConcurrencyProbe::default());
    let pool = cluster_pool(5 * SECOND);
    let hold_past_ttl = rules.ttl + rules.skew_margin + 30 * SECOND;
    let engine_a = build_shared_engine(
        backend_a,
        pool.clone(),
        SharedPoolWorker::<EngineA>::new(Some("shard-1"), hold_past_ttl, &probe),
    );
    let engine_b = build_shared_engine(
        base,
        pool,
        SharedPoolWorker::<EngineB>::new(Some("shard-1"), SECOND, &probe),
    );

    engine_a
        .submit::<SharedPoolWorker<EngineA>>(tenant(), 1)
        .await
        .expect("submit a");
    let stop = Arc::new(Notify::new());
    let serve_a = tokio::spawn({
        let engine = engine_a.clone();
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });
    let serve_b = tokio::spawn({
        let engine = engine_b.clone();
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    tokio::time::sleep(rules.ttl + rules.skew_margin + 5 * SECOND).await;
    engine_b
        .submit::<SharedPoolWorker<EngineB>>(tenant(), 2)
        .await
        .expect("submit b");
    wait_for_completions(&memory, &probe, 2).await;
    stop.notify_waiters();
    let _ = tokio::join!(serve_a, serve_b);

    assert!(flaky_store.writes.load(Ordering::SeqCst) >= 3);
    assert_eq!(probe.completed.load(Ordering::SeqCst), 2);
    assert_eq!(probe.max_active.load(Ordering::SeqCst), 1);
}

struct DelayedDeleteStore {
    inner: Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    delay: Duration,
}

#[async_trait]
impl VersionedStore<PoolPermitKey, Lease> for DelayedDeleteStore {
    async fn read(&self, key: &PoolPermitKey) -> anyhow::Result<Versioned<Lease>> {
        self.inner.read(key).await
    }

    async fn write(
        &self,
        key: &PoolPermitKey,
        expected: Revision,
        value: &Lease,
    ) -> anyhow::Result<WriteOutcome> {
        self.inner.write(key, expected, value).await
    }

    async fn delete(
        &self,
        key: &PoolPermitKey,
        expected: Revision,
    ) -> anyhow::Result<DeleteOutcome> {
        tokio::time::sleep(self.delay).await;
        self.inner.delete(key, expected).await
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_drains_pending_shared_pool_release() {
    let memory = MemoryBackend::default();
    let base = memory.backend();
    let delayed = Arc::new(DelayedDeleteStore {
        inner: Arc::clone(&base.pool_permits),
        delay: Duration::from_millis(500),
    });
    let backend = Backend {
        pool_permits: delayed,
        ..base.clone()
    };
    let probe = Arc::new(ConcurrencyProbe::default());
    let engine = build_shared_engine(
        backend,
        cluster_pool(5 * SECOND),
        SharedPoolWorker::<EngineA>::new(Some("shard-1"), Duration::ZERO, &probe),
    );
    engine
        .submit::<SharedPoolWorker<EngineA>>(tenant(), 1)
        .await
        .expect("submit task");

    let stop = Arc::new(Notify::new());
    let serve = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    for _ in 0..50 {
        if probe.completed.load(Ordering::SeqCst) == 1 && memory.is_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.notify_one();
    let _ = serve.await.expect("serve joins cleanly");

    let key = PoolPermitKey {
        pool: "storage".to_owned(),
        key: Some("shard-1".to_owned()),
        seat: 0,
    };
    let entry = base.pool_permits.read(&key).await.expect("read seat");
    assert_eq!(
        entry.value, None,
        "shutdown must wait for delayed shared pool delete before returning"
    );
}

struct LeakPermitWorker {
    leaked: Arc<parking_lot::Mutex<Option<Permit>>>,
    done: Arc<AtomicUsize>,
}

#[async_trait]
impl Worker for LeakPermitWorker {
    const NAME: &'static str = "leak_permit.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        task_key(*input)
    }

    async fn run(&self, ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        let permit = ctx.pool("storage").key("shard-1").await?;
        *self.leaked.lock() = Some(permit);
        self.done.fetch_add(1, Ordering::SeqCst);
        Ok(Outcome::done(()))
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_times_out_if_a_permit_is_leaked() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let ttl = backend.lease_rules.ttl;
    let leaked = Arc::new(parking_lot::Mutex::new(None));
    let done = Arc::new(AtomicUsize::new(0));
    let config = EngineConfig::default()
        .with_lane(
            LaneId::new(LeakPermitWorker::NAME, Lane::DEFAULT),
            LaneConfig::new(nonzero(1), 10 * MINUTE),
        )
        .with_pool("storage", cluster_pool(5 * SECOND));
    let engine = Engine::builder()
        .config(config)
        .module(|module| {
            module
                .worker(LeakPermitWorker {
                    leaked: Arc::clone(&leaked),
                    done: Arc::clone(&done),
                })
                .pool("storage");
        })
        .build(backend)
        .expect("engine builds");

    engine
        .submit::<LeakPermitWorker>(tenant(), 1)
        .await
        .expect("submit task");
    let stop = Arc::new(Notify::new());
    let serve = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    for _ in 0..50 {
        if done.load(Ordering::SeqCst) == 1 && memory.is_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.notify_one();
    let _ = tokio::time::timeout(ttl + 5 * SECOND, serve)
        .await
        .expect("shutdown drain must time out instead of hanging on a leaked permit")
        .expect("serve joins cleanly");
    drop(leaked.lock().take());
}
