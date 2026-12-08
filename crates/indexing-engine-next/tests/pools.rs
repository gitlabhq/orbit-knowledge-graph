mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use indexing_engine_next::backend::{PoolPermitKey, Revision};
use indexing_engine_next::lease::{Fence, HeldLease, HolderId, Lease};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{ClusterPoolConfig, Lane, LaneConfig, PoolConfig};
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
    let pool = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(1),
        unknown_key: nonzero(1),
        max_wait: 10 * SECOND,
    });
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

struct PodPoolWorker<const ID: u8> {
    pool: &'static str,
    key: Option<&'static str>,
    hold_for: Duration,
    probe: Arc<ConcurrencyProbe>,
}

#[async_trait]
impl Worker for PodPoolWorker<1> {
    const NAME: &'static str = "pod_one.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        task_key(*input)
    }

    async fn run(&self, ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        let request = ctx.pool(self.pool);
        let request = match self.key {
            Some(key) => request.key(key),
            None => request,
        };
        let _permit = request.await?;
        self.probe.enter();
        tokio::time::sleep(self.hold_for).await;
        self.probe.exit();
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Worker for PodPoolWorker<2> {
    const NAME: &'static str = "pod_two.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        task_key(*input)
    }

    async fn run(&self, ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        let request = ctx.pool(self.pool);
        let request = match self.key {
            Some(key) => request.key(key),
            None => request,
        };
        let _permit = request.await?;
        self.probe.enter();
        tokio::time::sleep(self.hold_for).await;
        self.probe.exit();
        Ok(Outcome::done(()))
    }
}

fn build_pod_engine<W: Worker>(
    backend: indexing_engine_next::backend::Backend,
    pool: PoolConfig,
    worker: W,
) -> Engine {
    let config = EngineConfig::default()
        .with_lane(
            LaneId::new(W::NAME, Lane::DEFAULT),
            LaneConfig::new(nonzero(1), 10 * MINUTE),
        )
        .with_pool("storage", pool);
    Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(worker).pool("storage");
        })
        .build(backend)
        .expect("pod engine builds")
}

async fn run_two_pods(
    memory: &MemoryBackend,
    pod_a: Engine,
    pod_b: Engine,
    probe: &ConcurrencyProbe,
) {
    pod_a
        .submit::<PodPoolWorker<1>>(tenant(), 1)
        .await
        .expect("submit to pod a");
    pod_b
        .submit::<PodPoolWorker<2>>(tenant(), 2)
        .await
        .expect("submit to pod b");

    let stop_a = Arc::new(Notify::new());
    let stop_b = Arc::new(Notify::new());
    let serve_a = tokio::spawn({
        let stop = Arc::clone(&stop_a);
        async move { pod_a.serve(stop.notified()).await }
    });
    let serve_b = tokio::spawn({
        let stop = Arc::clone(&stop_b);
        async move { pod_b.serve(stop.notified()).await }
    });

    for _ in 0..200 {
        if probe.completed.load(Ordering::SeqCst) == 2 && memory.is_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    stop_a.notify_one();
    stop_b.notify_one();
    let _ = serve_a.await;
    let _ = serve_b.await;
}

#[tokio::test(start_paused = true)]
async fn two_pods_sharing_a_cluster_pool_serialize_on_the_same_key() {
    let memory = MemoryBackend::default();
    let probe = Arc::new(ConcurrencyProbe::default());
    let pool = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(1),
        unknown_key: nonzero(1),
        max_wait: 5 * SECOND,
    });
    let pod_a = build_pod_engine(
        memory.backend(),
        pool.clone(),
        PodPoolWorker::<1> {
            pool: "storage",
            key: Some("shard-1"),
            hold_for: 2 * SECOND,
            probe: Arc::clone(&probe),
        },
    );
    let pod_b = build_pod_engine(
        memory.backend(),
        pool,
        PodPoolWorker::<2> {
            pool: "storage",
            key: Some("shard-1"),
            hold_for: 2 * SECOND,
            probe: Arc::clone(&probe),
        },
    );

    run_two_pods(&memory, pod_a, pod_b, &probe).await;

    assert_eq!(probe.completed.load(Ordering::SeqCst), 2);
    assert_eq!(
        probe.max_active.load(Ordering::SeqCst),
        1,
        "two pods must not hold the same cluster pool key concurrently when per_key is 1"
    );
}

#[tokio::test(start_paused = true)]
async fn two_pods_sharing_a_cluster_pool_do_not_block_different_keys() {
    let memory = MemoryBackend::default();
    let probe = Arc::new(ConcurrencyProbe::default());
    let pool = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(1),
        unknown_key: nonzero(1),
        max_wait: SECOND,
    });
    let pod_a = build_pod_engine(
        memory.backend(),
        pool.clone(),
        PodPoolWorker::<1> {
            pool: "storage",
            key: Some("shard-1"),
            hold_for: 2 * SECOND,
            probe: Arc::clone(&probe),
        },
    );
    let pod_b = build_pod_engine(
        memory.backend(),
        pool,
        PodPoolWorker::<2> {
            pool: "storage",
            key: Some("shard-2"),
            hold_for: 2 * SECOND,
            probe: Arc::clone(&probe),
        },
    );

    run_two_pods(&memory, pod_a, pod_b, &probe).await;

    assert_eq!(probe.completed.load(Ordering::SeqCst), 2);
    assert_eq!(probe.max_active.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_cluster_pool_isolates_unknown_key_from_named_keys() {
    let memory = MemoryBackend::default();
    let probe = Arc::new(ConcurrencyProbe::default());
    let pool = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(1),
        unknown_key: nonzero(1),
        max_wait: SECOND,
    });
    let pod_a = build_pod_engine(
        memory.backend(),
        pool.clone(),
        PodPoolWorker::<1> {
            pool: "storage",
            key: Some("unknown"),
            hold_for: 2 * SECOND,
            probe: Arc::clone(&probe),
        },
    );
    let pod_b = build_pod_engine(
        memory.backend(),
        pool,
        PodPoolWorker::<2> {
            pool: "storage",
            key: None,
            hold_for: 2 * SECOND,
            probe: Arc::clone(&probe),
        },
    );

    run_two_pods(&memory, pod_a, pod_b, &probe).await;

    assert_eq!(probe.completed.load(Ordering::SeqCst), 2);
    assert_eq!(probe.max_active.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn an_expired_cluster_pool_permit_is_reclaimed_after_a_crash() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let now = backend.clock.now().await;
    let crashed_lease = Lease::Held(HeldLease {
        holder: HolderId::new("crashed-engine"),
        expires_at: now + backend.lease_rules.ttl,
        fence: Fence::default(),
    });
    let permit_key = PoolPermitKey {
        pool: "storage".to_owned(),
        key: Some("shard-1".to_owned()),
        slot: 0,
    };
    backend
        .pool_permits
        .write(&permit_key, Revision(0), &crashed_lease)
        .await
        .expect("seed crashed lease");

    let probe = Arc::new(ConcurrencyProbe::default());
    let wait_past_expiry = backend.lease_rules.ttl + backend.lease_rules.skew_margin + 5 * SECOND;
    let pool = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(1),
        unknown_key: nonzero(1),
        max_wait: wait_past_expiry,
    });
    let engine = build_pod_engine(
        backend,
        pool,
        PodPoolWorker::<1> {
            pool: "storage",
            key: Some("shard-1"),
            hold_for: SECOND,
            probe: Arc::clone(&probe),
        },
    );

    engine
        .submit::<PodPoolWorker<1>>(tenant(), 1)
        .await
        .expect("submit task");

    let stop = Arc::new(Notify::new());
    let serve = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });

    let started = memory.backend().clock.now().await;
    for _ in 0..1000 {
        if probe.completed.load(Ordering::SeqCst) == 1 && memory.is_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let finished = memory.backend().clock.now().await;

    stop.notify_one();
    let _ = serve.await;

    assert_eq!(probe.completed.load(Ordering::SeqCst), 1);
    let elapsed = finished.duration_since(started).unwrap_or_default();
    let min_expiry = memory.backend().lease_rules.ttl + memory.backend().lease_rules.skew_margin;
    assert!(
        elapsed >= min_expiry,
        "permit should only be reclaimed after ttl + skew_margin ({min_expiry:?}), elapsed {elapsed:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_long_cluster_pool_hold_renews_its_lease_across_ttl() {
    let memory = MemoryBackend::default();
    let rules = memory.backend().lease_rules;
    let hold_longer_than_ttl = rules.ttl + rules.skew_margin + 30 * SECOND;
    let probe = Arc::new(ConcurrencyProbe::default());
    let pool = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(1),
        unknown_key: nonzero(1),
        max_wait: 5 * SECOND,
    });
    let engine_a = build_pod_engine(
        memory.backend(),
        pool.clone(),
        PodPoolWorker::<1> {
            pool: "storage",
            key: Some("shard-1"),
            hold_for: hold_longer_than_ttl,
            probe: Arc::clone(&probe),
        },
    );
    let engine_b = build_pod_engine(
        memory.backend(),
        pool,
        PodPoolWorker::<2> {
            pool: "storage",
            key: Some("shard-1"),
            hold_for: SECOND,
            probe: Arc::clone(&probe),
        },
    );

    engine_a
        .submit::<PodPoolWorker<1>>(tenant(), 1)
        .await
        .expect("submit to engine a");
    let stop_a = Arc::new(Notify::new());
    let stop_b = Arc::new(Notify::new());
    let serve_a = tokio::spawn({
        let stop = Arc::clone(&stop_a);
        async move { engine_a.serve(stop.notified()).await }
    });
    let serve_b = tokio::spawn({
        let engine_b = engine_b.clone();
        let stop = Arc::clone(&stop_b);
        async move { engine_b.serve(stop.notified()).await }
    });

    tokio::time::sleep(rules.ttl + rules.skew_margin + 5 * SECOND).await;
    engine_b
        .submit::<PodPoolWorker<2>>(tenant(), 2)
        .await
        .expect("submit to engine b after initial ttl");

    for _ in 0..1000 {
        if probe.completed.load(Ordering::SeqCst) == 2 && memory.is_idle() {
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
        "engine_b must not steal engine_a's permit while engine_a renews it"
    );
}
