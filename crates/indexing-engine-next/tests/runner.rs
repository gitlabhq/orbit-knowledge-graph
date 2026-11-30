use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use indexing_engine_next::lease::{Fence, HolderId, Lease, LeaseRules};
use indexing_engine_next::ports::Ports;
use indexing_engine_next::prelude::*;
use indexing_engine_next::task::WorkerKey;
use indexing_engine_next::testkit::simulation::SimulatedNats;
use indexing_engine_next::{
    Engine, EngineConfig, EngineEvent, LaneConfig, LaneId, Observer, TaskStep,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(20),
};

const TICK: Duration = Duration::from_secs(20);

#[derive(Serialize, Deserialize)]
struct RunInput {
    work: Duration,
}

#[derive(Clone, Default)]
struct RecordRun {
    fences: Arc<Mutex<Vec<Fence>>>,
}

#[derive(Clone, Default)]
struct RecordWaits {
    waits: Arc<Mutex<Vec<Duration>>>,
    give_backs: Arc<Mutex<usize>>,
}

struct Cluster {
    nats: SimulatedNats,
    engine: Arc<Engine>,
    runs: RecordRun,
    waits: RecordWaits,
}

#[async_trait]
impl Worker for RecordRun {
    const NAME: &'static str = "runner.record";
    type Access = Exclusive;
    type Input = RunInput;
    type Output = ();

    fn key(_input: &RunInput) -> Key {
        Key::new("runner", 1)
    }

    async fn run(
        &self,
        ctx: &TaskContext<Exclusive>,
        input: RunInput,
    ) -> Result<Outcome<()>, TaskError> {
        tokio::time::sleep(input.work).await;
        self.fences.lock().push(ctx.fence());
        Ok(Outcome::done(()))
    }
}

impl Observer for RecordWaits {
    fn observe(&self, event: &EngineEvent) {
        let EngineEvent::Task(event) = event else {
            return;
        };
        match event.step {
            TaskStep::Started { waited, .. } => self.waits.lock().push(waited),
            TaskStep::GivenBack { .. } => *self.give_backs.lock() += 1,
            _ => {}
        }
    }
}

impl Cluster {
    fn start_one_pod(slots: u32) -> Self {
        let nats = SimulatedNats::default();
        let runs = RecordRun::default();
        let waits = RecordWaits::default();
        let engine = Arc::new(build_engine(&runs, &waits, slots));
        let serving = Arc::clone(&engine);
        let ports = nats.ports();
        tokio::spawn(async move { serving.serve(ports, HolderId::new("p1"), RULES).await });
        Self {
            nats,
            engine,
            runs,
            waits,
        }
    }

    async fn submit(&self, work: Duration) {
        let ports: Ports = self.nats.ports();
        self.engine
            .submit::<RecordRun>(
                &ports,
                Tenant::new("runner"),
                &RunInput { work },
                Lane::DEFAULT,
            )
            .await
            .expect("the submit reaches the queue");
    }

    async fn wait_for_runs(&self, runs: usize) -> Vec<Fence> {
        for _ in 0..100 {
            if self.runs.fences.lock().len() >= runs {
                return self.runs.fences.lock().clone();
            }
            self.nats.wait_whole_ticks_in(TICK).await;
        }
        panic!("only {} runs happened", self.runs.fences.lock().len());
    }
}

fn build_engine(runs: &RecordRun, waits: &RecordWaits, slots: u32) -> Engine {
    let lane = LaneId::new(RecordRun::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(slots).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(600)));
    let (runs, waits) = (runs.clone(), waits.clone());
    Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(runs);
            module.observer(waits);
        })
        .build()
        .expect("the engine builds")
}

#[tokio::test(start_paused = true)]
async fn each_run_of_a_key_gets_a_higher_fence_even_after_a_wipe() {
    let cluster = Cluster::start_one_pod(1);

    cluster.submit(Duration::ZERO).await;
    cluster.wait_for_runs(1).await;
    cluster.submit(Duration::ZERO).await;
    cluster.wait_for_runs(2).await;
    cluster.nats.wipe();
    cluster.nats.wait_whole_ticks_in(TICK).await;
    cluster.submit(Duration::ZERO).await;
    let fences = cluster.wait_for_runs(3).await;

    assert!(
        fences.windows(2).all(|pair| pair[0] < pair[1]),
        "the fences {fences:?} must rise from run to run"
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_fences_above_the_last_released_fence_and_releases_its_own() {
    let cluster = Cluster::start_one_pod(1);
    let ports = cluster.nats.ports();
    let key = WorkerKey {
        worker: RecordRun::NAME.to_owned(),
        key: Key::new("runner", 1),
    };
    let ahead_of_every_clock = Fence::new(u64::MAX / 2);
    let empty = ports
        .leases
        .read(&key)
        .await
        .expect("the store reads the key");
    let seeded = Lease::Released {
        fence: ahead_of_every_clock,
    };
    ports
        .leases
        .write(&key, empty.revision, &seeded)
        .await
        .expect("the store takes the released lease");

    cluster.submit(Duration::ZERO).await;
    let fences = cluster.wait_for_runs(1).await;
    let after = ports
        .leases
        .read(&key)
        .await
        .expect("the store reads the key");

    assert_eq!(fences, [Fence::new(u64::MAX / 2 + 1)]);
    assert_eq!(after.value, Some(Lease::Released { fence: fences[0] }));
}

#[tokio::test(start_paused = true)]
async fn a_started_task_reports_how_long_it_waited_since_its_submit() {
    let cluster = Cluster::start_one_pod(1);

    cluster.submit(3 * TICK).await;
    cluster.nats.wait_whole_ticks_in(TICK).await;
    cluster.submit(Duration::ZERO).await;
    cluster.wait_for_runs(2).await;

    let waits = cluster.waits.waits.lock().clone();
    assert_eq!(waits.len(), 2, "each run is delivered once: {waits:?}");
    assert!(waits[0] < TICK, "the first run starts at once: {waits:?}");
    assert!(
        waits[1] >= 2 * TICK,
        "the second run waits for the slot: {waits:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_reports_one_wait_when_it_starts_even_after_a_give_back() {
    let cluster = Cluster::start_one_pod(2);

    cluster.submit(3 * TICK).await;
    cluster.nats.wait_whole_ticks_in(TICK).await;
    cluster.submit(Duration::ZERO).await;
    cluster.wait_for_runs(2).await;

    let waits = cluster.waits.waits.lock().clone();
    let give_backs = *cluster.waits.give_backs.lock();
    assert!(give_backs >= 1, "the second run found the lease busy");
    assert_eq!(waits.len(), 2, "each run reports one wait: {waits:?}");
    assert!(
        waits[1] >= 2 * TICK,
        "the second run waits for the lease: {waits:?}"
    );
}
