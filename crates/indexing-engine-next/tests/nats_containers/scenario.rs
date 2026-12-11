use std::collections::HashSet;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::server::{connect_to_empty_nats, delete_every_stream};
use crate::spec_trace::{ActorObserver, Journal};
use indexing_engine_next::backend::Backend;
use indexing_engine_next::lease::{HolderId, LeaseRules};
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::testkit::{MemoryLedger, fail_every_nth_progress_read};
use indexing_engine_next::{Engine, EngineConfig, Exclusive, LaneConfig, Outcome};
use indexing_engine_next::{Key, Lane, LaneId, NonZeroDuration, Tenant};
use indexing_engine_next::{TaskContext, TaskError, Worker};

const KEYS: u32 = 12;
const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(2),
    renew_every: Duration::from_millis(500),
    skew_margin: Duration::from_millis(200),
};
const SETTINGS: NatsSettings = NatsSettings {
    replicas: 1,
    ack_wait: NonZeroDuration::from_secs(1),
    idle_poll: NonZeroDuration::from_millis(50),
    fetch_expires: NonZeroDuration::from_millis(200),
    stream_check: NonZeroDuration::from_millis(200),
};

#[derive(Serialize, Deserialize)]
struct WriteInput {
    key: u32,
}

#[derive(Clone, Default)]
struct SlowWrite {
    fail_first_attempt: bool,
    failed_once: Arc<Mutex<HashSet<u32>>>,
}

struct Cluster {
    client: async_nats::Client,
    worker: SlowWrite,
    ledger: Arc<MemoryLedger>,
    journal: Journal,
    faults: fn(Backend) -> Backend,
}

struct Pod {
    serving: JoinHandle<anyhow::Result<()>>,
    backend: Backend,
}

#[async_trait]
impl Worker for SlowWrite {
    const NAME: &'static str = "scenario.write";
    type Access = Exclusive;
    type Input = WriteInput;
    type Output = ();

    fn key(input: &WriteInput) -> Key {
        Key::new("scenario", input.key)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Exclusive>,
        input: WriteInput,
    ) -> Result<Outcome<()>, TaskError> {
        tokio::time::sleep(Duration::from_millis(300)).await;
        if self.fail_first_attempt && self.failed_once.lock().insert(input.key) {
            return Err(anyhow!("the store did not answer").into());
        }
        Ok(Outcome::done(()))
    }
}

impl Cluster {
    fn new(client: async_nats::Client, worker: SlowWrite, faults: fn(Backend) -> Backend) -> Self {
        Self {
            client,
            worker,
            ledger: Arc::new(MemoryLedger::default()),
            journal: Journal::default(),
            faults,
        }
    }

    async fn start_pod(&self, name: &'static str) -> Pod {
        let backend = open_backend(self.client.clone(), SETTINGS)
            .await
            .expect("the pod creates or joins the NATS resources");
        let backend = (self.faults)(Backend {
            lease_rules: RULES,
            ..backend
        });
        let engine = build_engine(
            &self.worker,
            &self.ledger,
            HolderId::new(name),
            self.journal.observer_for(name),
            backend.clone(),
        );
        let serving = tokio::spawn(async move { engine.serve(std::future::pending()).await });
        Pod { serving, backend }
    }

    async fn submit_every_key(&self, pod: &Pod) {
        let planner = build_engine(
            &self.worker,
            &self.ledger,
            HolderId::new("planner"),
            self.journal.observer_for("planner"),
            pod.backend.clone(),
        );
        for key in 0..KEYS {
            let input = WriteInput { key };
            let submitted = planner.submit::<SlowWrite>(tenant(), input);
            submitted.await.expect("the submit reaches NATS");
        }
    }

    async fn wait_until_every_job_is_done(&self) {
        for _ in 0..300 {
            if (0..KEYS).all(|key| self.is_done(key)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let tasks = self.ledger.find_tasks(SlowWrite::NAME);
        panic!("not every job ended done: {tasks:?}");
    }

    fn is_done(&self, key: u32) -> bool {
        let key = Key::new("scenario", key);
        let job = self.ledger.read_last_job(&tenant(), SlowWrite::NAME, &key);
        job.is_some_and(|job| job.is_done() && job.count_tasks() == 1)
    }
}

impl Pod {
    fn crash(self) {
        self.serving.abort();
    }

    async fn wait_until_it_stops(self) -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), self.serving)
            .await
            .expect("the pod stops after its task stream is gone")
            .expect("the pod does not panic")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_job_ends_done_after_a_pod_crash_and_after_a_nats_wipe() {
    let (client, _container) = connect_to_empty_nats().await;
    let cluster = Cluster::new(client.clone(), SlowWrite::default(), |backend| backend);

    let keys = usize::try_from(KEYS).unwrap_or(usize::MAX);
    let first = cluster.start_pod("p1").await;
    let second = cluster.start_pod("p2").await;
    cluster.submit_every_key(&first).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    first.crash();
    cluster.journal.record_crash("p1");
    cluster.wait_until_every_job_is_done().await;
    cluster.journal.wait_until_keys_finish(keys, 0).await;

    cluster.journal.record_wipe();
    delete_every_stream(&client).await;
    let after_wipe = cluster.journal.mark();
    let third = cluster.start_pod("p3").await;
    let stopped = second.wait_until_it_stops().await;
    assert!(
        stopped.is_err(),
        "a pod stops once NATS lost its streams, even when another pod opened them again first"
    );
    cluster.journal.record_crash("p2");

    cluster.submit_every_key(&third).await;
    cluster.wait_until_every_job_is_done().await;
    cluster
        .journal
        .wait_until_keys_finish(keys, after_wipe)
        .await;

    if let Ok(folder) = std::env::var("ENGINE_SPEC_NATS_TRACES") {
        cluster
            .journal
            .write_tla_traces(&PathBuf::from(folder))
            .expect("the traces of each key are written");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_job_ends_done_after_failed_runs_a_pod_crash_and_unreadable_progress() {
    let (client, _container) = connect_to_empty_nats().await;
    let worker = SlowWrite {
        fail_first_attempt: true,
        ..SlowWrite::default()
    };
    let cluster = Cluster::new(client, worker, |backend| {
        fail_every_nth_progress_read(backend, 3)
    });

    let first = cluster.start_pod("p1").await;
    let _second = cluster.start_pod("p2").await;
    let _third = cluster.start_pod("p3").await;
    cluster.submit_every_key(&first).await;
    tokio::time::sleep(Duration::from_millis(1400)).await;
    first.crash();
    let _fourth = cluster.start_pod("p4").await;

    cluster.wait_until_every_job_is_done().await;
}

fn tenant() -> Tenant {
    Tenant::new("scenario")
}

fn build_engine(
    worker: &SlowWrite,
    ledger: &Arc<MemoryLedger>,
    holder: HolderId,
    observer: ActorObserver,
    backend: Backend,
) -> Engine {
    let lane = LaneId::new(SlowWrite::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
    let worker = worker.clone();
    Engine::builder()
        .config(config)
        .ledger(ledger.clone())
        .holder(holder)
        .observer(observer)
        .module(|module| {
            module.worker(worker);
        })
        .build(backend)
        .expect("the scenario engine builds")
}
