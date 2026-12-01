use std::collections::{BTreeSet, VecDeque};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::lease::{HolderId, LeaseRules};
use indexing_engine_next::ports::Ports;
use indexing_engine_next::prelude::*;
use indexing_engine_next::task::{Delivery, TaskId, TaskMessage, TaskProgress, TaskQueue};
use indexing_engine_next::testkit::simulation::SimulatedNats;
use indexing_engine_next::versioned::{
    DeleteOutcome, Revision, Versioned, VersionedStore, WriteOutcome,
};
use indexing_engine_next::{
    Engine, EngineConfig, EngineEvent, JobSummary, LaneConfig, LaneId, Ledger, LedgerEntry,
    NextStep, Observer, TaskStep,
};
use parking_lot::Mutex;

const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(20),
};

const TICK: Duration = Duration::from_secs(20);

#[derive(Clone, Copy)]
enum Run {
    Done,
    Fail,
    Stall,
}

#[derive(Clone, Default)]
struct ScriptedRuns {
    script: Arc<Mutex<VecDeque<Run>>>,
    runs: Arc<AtomicUsize>,
}

struct SharedRuns(ScriptedRuns);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Seen {
    Failed(NextStep),
    Finished(Lane),
}

#[derive(Clone, Default)]
struct RecordSteps {
    seen: Arc<Mutex<Vec<Seen>>>,
    tasks: Arc<Mutex<BTreeSet<TaskId>>>,
}

struct FailEveryRead(Arc<dyn VersionedStore<TaskId, TaskProgress>>);

struct FailFirstMove {
    queue: Arc<dyn TaskQueue>,
    failed: AtomicBool,
}

struct FailFirstSubmitted {
    ledger: Arc<dyn Ledger>,
    failed: AtomicBool,
}

struct Cluster {
    nats: SimulatedNats,
    ports: Ports,
    engine: Arc<Engine>,
    steps: RecordSteps,
    runs: Arc<AtomicUsize>,
}

impl ScriptedRuns {
    async fn run_next(&self) -> Result<Outcome<()>, TaskError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        let run = self.script.lock().pop_front().unwrap_or(Run::Done);

        match run {
            Run::Done => Ok(Outcome::done(())),
            Run::Fail => Err(anyhow!("the source timed out").into()),
            Run::Stall => {
                tokio::time::sleep(10 * TICK).await;
                Ok(Outcome::done(()))
            }
        }
    }
}

#[async_trait]
impl Worker for ScriptedRuns {
    const NAME: &'static str = "faults.exclusive";
    type Access = Exclusive;
    type Input = u64;
    type Output = ();

    fn key(_input: &u64) -> Key {
        Key::new("faults", 1)
    }

    async fn run(
        &self,
        _ctx: &TaskContext<Exclusive>,
        _input: u64,
    ) -> Result<Outcome<()>, TaskError> {
        self.run_next().await
    }
}

#[async_trait]
impl Worker for SharedRuns {
    const NAME: &'static str = "faults.shared";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(_input: &u64) -> Key {
        Key::new("faults", 1)
    }

    async fn run(&self, _ctx: &TaskContext<Shared>, _input: u64) -> Result<Outcome<()>, TaskError> {
        self.0.run_next().await
    }
}

impl Observer for RecordSteps {
    fn observe(&self, event: &EngineEvent) {
        let EngineEvent::Task(event) = event else {
            return;
        };
        self.tasks.lock().insert(event.task.id);

        let seen = match &event.step {
            TaskStep::Failed { next, .. } => Seen::Failed(next.clone()),
            TaskStep::Finished { .. } => Seen::Finished(event.task.lane.clone()),
            _ => return,
        };
        self.seen.lock().push(seen);
    }
}

#[async_trait]
impl VersionedStore<TaskId, TaskProgress> for FailEveryRead {
    async fn read(&self, _task: &TaskId) -> anyhow::Result<Versioned<TaskProgress>> {
        Err(anyhow!("the store is unreachable"))
    }

    async fn write(
        &self,
        task: &TaskId,
        expected: Revision,
        progress: &TaskProgress,
    ) -> anyhow::Result<WriteOutcome> {
        self.0.write(task, expected, progress).await
    }

    async fn delete(&self, task: &TaskId, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(task, expected).await
    }
}

#[async_trait]
impl TaskQueue for FailFirstMove {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        if message.lane == Lane::BACKFILL && !self.failed.swap(true, Ordering::SeqCst) {
            return Err(anyhow!("the queue is unreachable"));
        }
        self.queue.publish(message).await
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        self.queue.pull(lane, max).await
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        self.queue.wait_for_ready(lane).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        self.queue.wait_until_closed().await
    }
}

#[async_trait]
impl Ledger for FailFirstSubmitted {
    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()> {
        if let LedgerEntry::TaskSubmitted { .. } = entry
            && !self.failed.swap(true, Ordering::SeqCst)
        {
            return Err(anyhow!("the ledger is unreachable"));
        }
        self.ledger.record(entry).await
    }

    async fn find_last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        self.ledger.find_last_job(tenant, worker, key).await
    }
}

impl Cluster {
    fn start_one_pod(runs: &[Run], break_ports: impl FnOnce(Ports) -> Ports) -> Self {
        let nats = SimulatedNats::default();
        let steps = RecordSteps::default();
        let scripted = ScriptedRuns {
            script: Arc::new(Mutex::new(runs.iter().copied().collect())),
            runs: Arc::default(),
        };
        let runs = Arc::clone(&scripted.runs);
        let engine = Arc::new(build_engine(scripted, &steps));

        let serving = Arc::clone(&engine);
        let ports = break_ports(nats.ports());
        let served = ports.clone();
        tokio::spawn(async move { serving.serve(served, HolderId::new("p1"), RULES).await });

        Self {
            nats,
            ports,
            engine,
            steps,
            runs,
        }
    }

    async fn submit<W: Worker<Input = u64>>(&self) {
        self.try_submit::<W>()
            .await
            .expect("the submit reaches the queue");
    }

    async fn try_submit<W: Worker<Input = u64>>(&self) -> anyhow::Result<TaskId> {
        self.engine
            .submit::<W>(&self.ports, Tenant::new("faults"), &1, Lane::DEFAULT)
            .await
    }

    async fn read_last_job<W: Worker<Input = u64>>(&self) -> Option<JobSummary> {
        let tenant = Tenant::new("faults");
        let key = W::key(&1);
        let ledger = &self.nats.ports().ledger;
        let job = ledger.find_last_job(&tenant, W::NAME, &key).await;
        job.expect("the ledger reads the job")
    }

    async fn wait_until_settled(&self) -> Vec<Seen> {
        for _ in 0..200 {
            let seen = self.steps.seen.lock().clone();
            let settled = seen.iter().any(|step| {
                matches!(
                    step,
                    Seen::Finished(_) | Seen::Failed(NextStep::DeadLetter { .. })
                )
            });
            if settled {
                return seen;
            }
            self.nats.wait_whole_ticks_in(TICK).await;
        }
        panic!("the task never settled: {:?}", self.steps.seen.lock());
    }

    async fn find_tasks_with_progress(&self) -> Vec<TaskId> {
        let tasks = self.steps.tasks.lock().clone();
        let progress = self.nats.ports().progress;
        let mut left = Vec::new();
        for task in tasks {
            let entry = progress.read(&task).await;
            if entry.expect("the store reads the progress").value.is_some() {
                left.push(task);
            }
        }
        left
    }

    fn count_runs(&self) -> usize {
        self.runs.load(Ordering::SeqCst)
    }
}

fn build_engine(scripted: ScriptedRuns, steps: &RecordSteps) -> Engine {
    let mut config = EngineConfig::default();
    for worker in [ScriptedRuns::NAME, SharedRuns::NAME] {
        let backfill = LaneId::new(worker, Lane::BACKFILL);
        let live = LaneConfig::new(NonZeroU32::MIN, 3 * TICK).on_timeout(backfill.clone());
        config = config
            .with_lane(LaneId::new(worker, Lane::DEFAULT), live)
            .with_lane(backfill, LaneConfig::new(NonZeroU32::MIN, 30 * TICK));
    }

    let shared = SharedRuns(scripted.clone());
    let steps = steps.clone();
    Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(scripted);
            module.worker(shared);
            module.observer(steps);
        })
        .build()
        .expect("the engine builds")
}

fn retry_after(secs: u64) -> Seen {
    Seen::Failed(NextStep::Retry {
        after: Duration::from_secs(secs),
    })
}

fn fail_every_progress_read(ports: Ports) -> Ports {
    Ports {
        progress: Arc::new(FailEveryRead(ports.progress.clone())),
        ..ports
    }
}

#[tokio::test(start_paused = true)]
async fn a_move_that_fails_to_publish_moves_on_the_next_delivery() {
    let cluster = Cluster::start_one_pod(&[Run::Stall, Run::Stall, Run::Done], |ports| Ports {
        queue: Arc::new(FailFirstMove {
            queue: ports.queue.clone(),
            failed: AtomicBool::new(false),
        }),
        ..ports
    });

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    let moved = Seen::Failed(NextStep::MoveLane { to: Lane::BACKFILL });
    assert_eq!(seen, [moved, Seen::Finished(Lane::BACKFILL)]);
    assert_eq!(cluster.count_runs(), 3);
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_finished_run_settles_when_its_progress_is_unreadable() {
    let cluster = Cluster::start_one_pod(&[Run::Fail, Run::Done], fail_every_progress_read);

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(seen, [retry_after(1), Seen::Finished(Lane::DEFAULT)]);
    assert_eq!(cluster.count_runs(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failed_run_settles_when_its_progress_is_unreadable() {
    let cluster =
        Cluster::start_one_pod(&[Run::Fail, Run::Fail, Run::Done], fail_every_progress_read);

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        seen,
        [
            retry_after(1),
            retry_after(1),
            Seen::Finished(Lane::DEFAULT)
        ]
    );
    assert_eq!(cluster.count_runs(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_submit_retried_after_a_failed_ledger_write_records_its_job() {
    let cluster = Cluster::start_one_pod(&[Run::Done], |ports| Ports {
        ledger: Arc::new(FailFirstSubmitted {
            ledger: ports.ledger.clone(),
            failed: AtomicBool::new(false),
        }),
        ..ports
    });

    let failed = cluster.try_submit::<ScriptedRuns>().await;
    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;
    let job = cluster.read_last_job::<ScriptedRuns>().await;

    assert!(failed.is_err(), "the first submit sees the ledger fail");
    assert_eq!(seen, [Seen::Finished(Lane::DEFAULT)]);
    let job = job.expect("the ledger holds the job of the retried submit");
    assert!(job.is_done(), "{job:?}");
    assert_eq!(job.count_tasks(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_second_submit_while_the_first_is_pending_counts_one_task() {
    let cluster = Cluster::start_one_pod(&[Run::Done], |ports| ports);

    cluster.submit::<ScriptedRuns>().await;
    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;
    let job = cluster.read_last_job::<ScriptedRuns>().await;

    assert_eq!(seen, [Seen::Finished(Lane::DEFAULT)]);
    assert_eq!(cluster.count_runs(), 1, "the second submit joins the first");
    let job = job.expect("the ledger holds the job");
    assert!(job.is_done(), "{job:?}");
    assert_eq!(job.count_tasks(), 1);
}
