use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use futures::TryStreamExt;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::server::connect_to_empty_nats;
use indexing_engine_next::lease::{HolderId, LeaseRules};
use indexing_engine_next::nats::{NatsSettings, NatsTransport};
use indexing_engine_next::ports::Ports;
use indexing_engine_next::task::{TaskId, TaskProgress};
use indexing_engine_next::testkit::MemoryLedger;
use indexing_engine_next::testkit::memory::MemoryDoneEvents;
use indexing_engine_next::versioned::{
    DeleteOutcome, Revision, Versioned, VersionedStore, WriteOutcome,
};
use indexing_engine_next::{Engine, Exclusive, Outcome, TaskContext, TaskError, Worker};
use indexing_engine_next::{EngineConfig, LaneConfig};
use indexing_engine_next::{Key, Lane, LaneId, NonZeroDuration, Tenant};

const KEYS: u32 = 12;
const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(2),
    renew_every: Duration::from_millis(500),
    skew_margin: Duration::from_millis(200),
};
const SETTINGS: NatsSettings = NatsSettings {
    replicas: 1,
    ack_wait: NonZeroDuration::from_millis(1500),
    idle_poll: NonZeroDuration::from_millis(50),
    fetch_expires: NonZeroDuration::from_millis(200),
    stream_check: NonZeroDuration::from_millis(200),
};

#[derive(Serialize, Deserialize)]
struct WriteInput {
    key: u32,
}

#[derive(Clone, Default)]
struct FailFirstAttempt {
    failed_once: Arc<Mutex<HashSet<u32>>>,
}

struct FailEveryThirdRead {
    progress: Arc<dyn VersionedStore<TaskId, TaskProgress>>,
    reads: AtomicUsize,
    failed_reads: Arc<AtomicUsize>,
}

struct Pod {
    serving: JoinHandle<anyhow::Result<()>>,
}

#[async_trait]
impl Worker for FailFirstAttempt {
    const NAME: &'static str = "chaos.write";
    type Access = Exclusive;
    type Input = WriteInput;
    type Output = ();

    fn key(input: &WriteInput) -> Key {
        Key::new("chaos", input.key)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Exclusive>,
        input: WriteInput,
    ) -> Result<Outcome<()>, TaskError> {
        tokio::time::sleep(Duration::from_millis(300)).await;
        if self.failed_once.lock().insert(input.key) {
            return Err(anyhow!("the store did not answer").into());
        }
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl VersionedStore<TaskId, TaskProgress> for FailEveryThirdRead {
    async fn read(&self, task: &TaskId) -> anyhow::Result<Versioned<TaskProgress>> {
        if self.reads.fetch_add(1, Ordering::SeqCst) % 3 == 2 {
            self.failed_reads.fetch_add(1, Ordering::SeqCst);
            return Err(anyhow!("the progress entry does not decode"));
        }
        self.progress.read(task).await
    }

    async fn write(
        &self,
        task: &TaskId,
        expected: Revision,
        progress: &TaskProgress,
    ) -> anyhow::Result<WriteOutcome> {
        self.progress.write(task, expected, progress).await
    }

    async fn delete(&self, task: &TaskId, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        self.progress.delete(task, expected).await
    }
}

impl Pod {
    async fn start(
        client: &async_nats::Client,
        name: &str,
        worker: &FailFirstAttempt,
        ledger: &Arc<MemoryLedger>,
        failed_reads: &Arc<AtomicUsize>,
    ) -> (Self, Ports) {
        let transport = NatsTransport::open(client.clone(), SETTINGS)
            .await
            .expect("the pod creates or joins the NATS resources");
        let ports = build_flaky_ports(&transport, ledger, failed_reads);
        let engine = build_engine(worker);
        let served = ports.clone();
        let holder = HolderId::new(name);
        let serving = tokio::spawn(async move { engine.serve(served, holder, RULES).await });
        (Self { serving }, ports)
    }

    fn crash(self) {
        self.serving.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_job_ends_done_after_failed_runs_a_pod_crash_and_unreadable_progress() {
    let (client, _container) = connect_to_empty_nats().await;
    let worker = FailFirstAttempt::default();
    let ledger = Arc::new(MemoryLedger::default());
    let failed_reads = Arc::new(AtomicUsize::new(0));
    let planner = build_engine(&worker);

    let (first, ports) = Pod::start(&client, "p1", &worker, &ledger, &failed_reads).await;
    let (_second, _) = Pod::start(&client, "p2", &worker, &ledger, &failed_reads).await;
    let (_third, _) = Pod::start(&client, "p3", &worker, &ledger, &failed_reads).await;
    for key in 0..KEYS {
        let input = WriteInput { key };
        let submitted = planner.submit::<FailFirstAttempt>(&ports, tenant(), &input, Lane::DEFAULT);
        submitted.await.expect("the submit reaches NATS");
    }
    tokio::time::sleep(Duration::from_millis(1400)).await;
    first.crash();
    let (_fourth, _) = Pod::start(&client, "p4", &worker, &ledger, &failed_reads).await;
    wait_until_every_job_is_done(&ledger).await;

    let entries = list_progress_entries(&client).await;
    let without_expiry: Vec<&String> = entries
        .iter()
        .filter(|(_, ttl)| ttl.is_none())
        .map(|(subject, _)| subject)
        .collect();
    assert!(
        failed_reads.load(Ordering::SeqCst) > 0,
        "no progress read failed"
    );
    assert_eq!(without_expiry, Vec::<&String>::new());
}

fn tenant() -> Tenant {
    Tenant::new("chaos")
}

fn build_flaky_ports(
    transport: &NatsTransport,
    ledger: &Arc<MemoryLedger>,
    failed_reads: &Arc<AtomicUsize>,
) -> Ports {
    let ports = transport.ports(ledger.clone(), Arc::new(MemoryDoneEvents::default()));
    Ports {
        progress: Arc::new(FailEveryThirdRead {
            progress: ports.progress.clone(),
            reads: AtomicUsize::new(0),
            failed_reads: failed_reads.clone(),
        }),
        ..ports
    }
}

fn build_engine(worker: &FailFirstAttempt) -> Engine {
    let lane = LaneId::new(FailFirstAttempt::NAME, Lane::DEFAULT);
    let slots = NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN);
    let config =
        EngineConfig::default().with_lane(lane, LaneConfig::new(slots, Duration::from_secs(60)));
    let worker = worker.clone();
    Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(worker);
        })
        .build()
        .expect("the chaos engine builds")
}

async fn wait_until_every_job_is_done(ledger: &MemoryLedger) {
    for _ in 0..600 {
        let done = (0..KEYS)
            .filter(|key| {
                let key = Key::new("chaos", key);
                let job = ledger.read_last_job(&tenant(), FailFirstAttempt::NAME, &key);
                job.is_some_and(|job| job.is_done() && job.count_tasks() == 1)
            })
            .count();
        if done == usize::try_from(KEYS).unwrap_or(usize::MAX) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "not every job ended done: {:?}",
        ledger.find_tasks(FailFirstAttempt::NAME)
    );
}

async fn list_progress_entries(client: &async_nats::Client) -> Vec<(String, Option<String>)> {
    let jetstream = async_nats::jetstream::new(client.clone());
    let bucket = jetstream
        .get_stream("KV_orbit_engine_state")
        .await
        .expect("the state bucket exists");
    let subjects: Vec<(String, usize)> = bucket
        .info_with_subjects("$KV.orbit_engine_state.progress.>")
        .await
        .expect("NATS lists the subjects of the bucket")
        .try_collect()
        .await
        .expect("NATS lists every subject");

    let mut entries = Vec::new();
    for (subject, _) in subjects {
        let Ok(entry) = bucket.get_last_raw_message_by_subject(&subject).await else {
            continue;
        };
        let ttl = entry
            .headers
            .get("Nats-TTL")
            .map(|ttl| ttl.as_str().to_owned());
        entries.push((subject, ttl));
    }
    entries
}
