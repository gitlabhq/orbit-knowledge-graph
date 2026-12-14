use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use indexing_engine_next::backend::{Clock, Delivery, InFlight, WorkerKey};
use indexing_engine_next::lease::{Fence, Lease};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::testkit::{InterceptQueue, Testkit};
use indexing_engine_next::{Engine, EngineConfig, Lane, LaneConfig, LaneId, Worker};
use orbit_observability::indexer::engine_next as metric;
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::support::{
    ExclusivePlanner, ExclusiveWorker, HOUR, MetricHarness, Run, RunningEngine, SECOND,
    TaskPlanner, events, nonzero, task_key, tenant, wait_until,
};

struct SignalTimeoutClock {
    inner: Arc<dyn Clock>,
    timeout: Duration,
    fire: Arc<Notify>,
}

#[async_trait]
impl Clock for SignalTimeoutClock {
    async fn now(&self) -> SystemTime {
        self.inner.now().await
    }

    async fn sleep(&self, duration: Duration) {
        if duration == self.timeout {
            self.fire.notified().await;
            return;
        }
        self.inner.sleep(duration).await;
    }
}

struct BlockingWorker {
    started: Arc<Notify>,
}

#[async_trait]
impl Worker for BlockingWorker {
    const NAME: &'static str = "clock.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        Key::new("clock", input)
    }

    async fn run(&self, _ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        self.started.notify_one();
        std::future::pending::<()>().await;
        Ok(Outcome::done(()))
    }
}

#[derive(Clone, Default)]
struct FenceWorker {
    fences: Arc<Mutex<Vec<Fence>>>,
}

#[async_trait]
impl Worker for FenceWorker {
    const NAME: &'static str = "exclusive.worker";
    type Access = Exclusive;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> Key {
        task_key(*input)
    }

    async fn run(
        &self,
        ctx: &TaskContext<Exclusive>,
        _input: u64,
    ) -> Result<Outcome<()>, TaskError> {
        self.fences.lock().push(ctx.fence());
        Ok(Outcome::done(()))
    }
}

fn exclusive_flow(slots: u32, worker: ExclusiveWorker, metrics: &MetricHarness) -> Testkit {
    let lane = LaneConfig::new(nonzero(slots), HOUR);
    Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT), lane),
            )
            .meter(&metrics.meter)
            .module(|engine| {
                engine.worker(worker).planner(ExclusivePlanner::default());
            }),
    )
}

#[tokio::test(start_paused = true)]
async fn each_run_of_a_key_gets_a_higher_fence_even_after_a_wipe() {
    let worker = FenceWorker::default();
    let fences = Arc::clone(&worker.fences);
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(worker)
            .planner(TaskPlanner::<FenceWorker>::default());
    }));

    kit.fire::<TaskPlanner<FenceWorker>>(events([1])).await;
    kit.run_until_idle().await;
    tokio::time::sleep(SECOND).await;
    kit.fire::<TaskPlanner<FenceWorker>>(events([1])).await;
    kit.run_until_idle().await;
    tokio::time::sleep(SECOND).await;
    kit.wipe();
    kit.fire::<TaskPlanner<FenceWorker>>(events([1])).await;
    kit.run_until_idle().await;

    let fences = fences.lock().clone();
    assert_eq!(fences.len(), 3, "{fences:?}");
    assert!(
        fences.windows(2).all(|pair| pair[0] < pair[1]),
        "the fences {fences:?} must rise from run to run"
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_fences_above_the_last_released_fence_and_releases_its_own() {
    let worker = FenceWorker::default();
    let fences = Arc::clone(&worker.fences);
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(worker)
            .planner(TaskPlanner::<FenceWorker>::default());
    }));
    let leases = kit.backend().leases();
    let key = WorkerKey {
        worker: FenceWorker::NAME.to_owned(),
        key: task_key(1),
    };
    let ahead_of_every_clock = Lease::Released {
        fence: Fence::new(u64::MAX / 2),
    };
    let empty = leases.read(&key).await.expect("the store reads the key");
    let seeded = leases.write(&key, empty.revision, &ahead_of_every_clock);
    seeded.await.expect("the store takes the released lease");

    kit.fire::<TaskPlanner<FenceWorker>>(events([1])).await;
    kit.run_until_idle().await;
    let after = leases.read(&key).await.expect("the store reads the key");

    let fences = fences.lock().clone();
    assert_eq!(fences, [Fence::new(u64::MAX / 2 + 1)]);
    assert_eq!(after.value, Some(Lease::Released { fence: fences[0] }));
}

#[tokio::test(start_paused = true)]
async fn a_started_task_reports_how_long_it_waited_since_its_submit() {
    let metrics = MetricHarness::new();
    let worker = ExclusiveWorker::default().runs(1, [Run::Sleep(60 * SECOND)]);
    let kit = exclusive_flow(1, worker, &metrics);

    kit.fire::<ExclusivePlanner>(events([1])).await;
    tokio::time::sleep(20 * SECOND).await;
    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;
    metrics.flush();

    let (count, sum) = metrics.histogram(
        metric::TASK_WAIT_DURATION.otel_name,
        &[("worker", "exclusive.worker"), ("lane", "default")],
    );
    assert_eq!(count, 2);
    assert!((sum - 40.0).abs() < 0.001, "expected 40s wait, got {sum}");
}

#[tokio::test(start_paused = true)]
async fn a_run_reports_one_wait_when_it_starts_even_after_a_give_back() {
    let metrics = MetricHarness::new();
    let worker = ExclusiveWorker::default().runs(1, [Run::Sleep(60 * SECOND)]);
    let kit = exclusive_flow(2, worker, &metrics);

    kit.fire::<ExclusivePlanner>(events([1])).await;
    tokio::time::sleep(20 * SECOND).await;
    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;
    metrics.flush();

    let give_backs = metrics.counter(
        metric::TASK_ERRORS.otel_name,
        &[
            ("worker", "exclusive.worker"),
            ("lane", "default"),
            ("step", "given_back"),
            ("error_kind", "lease_held"),
        ],
    );
    let (count, sum) = metrics.histogram(
        metric::TASK_WAIT_DURATION.otel_name,
        &[("worker", "exclusive.worker"), ("lane", "default")],
    );
    assert!(give_backs >= 1, "the second run found the lease busy");
    assert_eq!(count, 2, "each run reports one wait");
    assert!(sum >= 40.0, "the second run waits for the lease: {sum}");
}

#[tokio::test]
async fn a_lane_timeout_follows_the_backend_clock() {
    let memory = MemoryBackend::default();
    let metrics = MetricHarness::new();
    let timeout = 10 * SECOND;
    let started = Arc::new(Notify::new());
    let fire = Arc::new(Notify::new());
    let backend = memory.backend();
    let clock = SignalTimeoutClock {
        inner: Arc::clone(&backend.clock),
        timeout,
        fire: Arc::clone(&fire),
    };
    let backend = backend.with_clock(Arc::new(clock));
    let lane = LaneId::new(BlockingWorker::NAME, Lane::DEFAULT);
    let config = EngineConfig::default().with_lane(lane, LaneConfig::new(nonzero(1), timeout));
    let engine = Engine::builder()
        .config(config)
        .meter(&metrics.meter)
        .module(|module| {
            module.worker(BlockingWorker {
                started: Arc::clone(&started),
            });
        })
        .build(backend)
        .expect("the engine builds");

    engine
        .submit::<BlockingWorker>(tenant(), 1)
        .await
        .expect("the task submits");
    let serving = RunningEngine::start(engine);

    started.notified().await;
    fire.notify_one();
    let timed_out = wait_until(50, Duration::from_millis(10), || {
        metrics.flush();
        metrics.counter(
            metric::TASK_FAILURES.otel_name,
            &[("worker", "clock.worker"), ("error_kind", "timed_out")],
        ) >= 1
    })
    .await;
    if timed_out {
        let _ = serving.stop().await;
    } else {
        serving.abort();
    }

    assert!(
        timed_out,
        "the lane timeout must fire when the backend clock wakes"
    );
}

#[tokio::test(start_paused = true)]
async fn a_key_value_store_moves_bytes_without_copying() {
    use bytes::Bytes;
    use indexing_engine_next::backend::{KeyValueStore, Revision};
    use indexing_engine_next::testkit::InterceptStore;

    let memory = MemoryBackend::default();
    let base = memory.backend();
    let payload = Bytes::from(b"{\"task\":1}".to_vec());
    let addr = payload.as_ptr() as usize;

    let store = InterceptStore::new(Arc::clone(&base.state)).on_write(
        move |key, expected, value, inner| async move {
            assert_eq!(
                value.as_ptr() as usize,
                addr,
                "write hook receives the same buffer"
            );
            inner.write(&key, expected, value).await
        },
    );
    store
        .write("test.zero_copy", Revision(0), payload)
        .await
        .expect("write succeeds");
    let stored = store.read("test.zero_copy").await.expect("read succeeds");
    let read_bytes = stored.value.expect("entry exists");
    assert_eq!(
        read_bytes.as_ptr() as usize,
        addr,
        "read returns the same Bytes buffer without copying"
    );
}

struct CountingInFlight {
    inner: Box<dyn InFlight>,
    progress_acks: Arc<AtomicUsize>,
}

#[async_trait]
impl InFlight for CountingInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        self.inner.ack().await
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        self.progress_acks.fetch_add(1, Ordering::SeqCst);
        self.inner.ack_progress().await
    }

    async fn nack(&self, delay: Duration) -> anyhow::Result<()> {
        self.inner.nack(delay).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_long_exclusive_run_sends_progress_acks_on_each_lease_renewal() {
    let memory = MemoryBackend::default();
    let base = memory.backend();
    let renew_every = base.lease_rules.renew_every;
    let progress_acks = Arc::new(AtomicUsize::new(0));
    let queue = InterceptQueue::new(Arc::clone(&base.queue)).on_pull({
        let progress_acks = Arc::clone(&progress_acks);
        move |lane, max, inner| {
            let progress_acks = Arc::clone(&progress_acks);
            async move {
                let deliveries = inner.pull(&lane, max).await?;
                Ok(deliveries
                    .into_iter()
                    .map(|delivery| Delivery {
                        in_flight: Box::new(CountingInFlight {
                            inner: delivery.in_flight,
                            progress_acks: Arc::clone(&progress_acks),
                        }),
                        ..delivery
                    })
                    .collect())
            }
        }
    });
    let backend = base.with_queue(Arc::new(queue));
    let lane = LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT);
    let config = EngineConfig::default().with_lane(lane, LaneConfig::new(nonzero(1), HOUR));
    let run_time = renew_every * 3 + 5 * SECOND;
    let metrics = MetricHarness::new();
    let engine = Engine::builder()
        .config(config)
        .meter(&metrics.meter)
        .module(|module| {
            module.worker(ExclusiveWorker::default().runs(1, [Run::Sleep(run_time)]));
        })
        .build(backend)
        .expect("the engine builds");

    engine
        .submit::<ExclusiveWorker>(tenant(), 1)
        .await
        .expect("the task submits");
    let serving = RunningEngine::start(engine);

    let finished = wait_until(200, SECOND, || {
        metrics.flush();
        metrics.counter(
            metric::TASKS_FINISHED.otel_name,
            &[("worker", ExclusiveWorker::NAME), ("outcome", "done")],
        ) == 1
    })
    .await;
    serving.stop().await.expect("the engine stops");

    assert!(finished, "the long exclusive task finishes");
    assert_eq!(
        progress_acks.load(Ordering::SeqCst),
        3,
        "each lease renewal must send a progress ack on the delivery"
    );
}
