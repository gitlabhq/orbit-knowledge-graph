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
    Engine, EngineConfig, EngineEvent, LaneConfig, LaneId, NextStep, Observer, TaskStep,
};
use parking_lot::Mutex;

const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(20),
};

const TICK: Duration = Duration::from_secs(20);
const MAX_DELIVERIES: usize = 1_000;

#[derive(Clone, Copy)]
enum Run {
    Done,
    Fail,
    FailForGood,
    Defer,
    DeferBriefly,
    Throttle,
    ThrottleForever,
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

struct Cluster {
    nats: SimulatedNats,
    engine: Arc<Engine>,
    steps: RecordSteps,
    runs: Arc<AtomicUsize>,
}

struct Setup {
    runs: Vec<Run>,
    live: LaneConfig,
    break_ports: fn(Ports) -> Ports,
}

impl ScriptedRuns {
    async fn run_next(&self) -> Result<Outcome<()>, TaskError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        let run = self.script.lock().pop_front().unwrap_or(Run::Done);

        match run {
            Run::Done => Ok(Outcome::done(())),
            Run::Fail => Err(anyhow!("the source timed out").into()),
            Run::FailForGood => Err(TaskError::permanent(anyhow!("the input is malformed"))),
            Run::Defer => Err(TaskError::defer(TICK, "the input is not ready")),
            Run::DeferBriefly => Err(TaskError::defer(
                Duration::from_millis(1),
                "the input is not ready",
            )),
            Run::Throttle => Err(TaskError::throttle(3 * TICK, "the source pushes back")),
            Run::ThrottleForever => Err(TaskError::throttle(Duration::MAX, "the source is gone")),
            Run::Stall => {
                tokio::time::sleep(10 * TICK).await;
                Ok(Outcome::done(()))
            }
        }
    }
}

#[async_trait]
impl Worker for ScriptedRuns {
    const NAME: &'static str = "errors.exclusive";
    type Access = Exclusive;
    type Input = u64;
    type Output = ();

    fn key(_input: &u64) -> Key {
        Key::new("errors", 1)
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
    const NAME: &'static str = "errors.shared";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(_input: &u64) -> Key {
        Key::new("errors", 1)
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

impl Setup {
    fn runs(runs: &[Run]) -> Self {
        Self {
            runs: runs.to_vec(),
            live: LaneConfig::new(NonZeroU32::MIN, 3 * TICK),
            break_ports: |ports| ports,
        }
    }

    fn live_lane(mut self, live: LaneConfig) -> Self {
        self.live = live;
        self
    }

    fn break_ports(mut self, break_ports: fn(Ports) -> Ports) -> Self {
        self.break_ports = break_ports;
        self
    }
}

impl Cluster {
    fn start_one_pod(setup: Setup) -> Self {
        let nats = SimulatedNats::default();
        let steps = RecordSteps::default();
        let scripted = ScriptedRuns {
            script: Arc::new(Mutex::new(setup.runs.iter().copied().collect())),
            runs: Arc::default(),
        };
        let runs = Arc::clone(&scripted.runs);
        let engine = Arc::new(build_engine(scripted, &steps, setup.live));

        let serving = Arc::clone(&engine);
        let ports = (setup.break_ports)(nats.ports());
        tokio::spawn(async move { serving.serve(ports, HolderId::new("p1"), RULES).await });

        Self {
            nats,
            engine,
            steps,
            runs,
        }
    }

    async fn submit<W: Worker<Input = u64>>(&self) {
        self.engine
            .submit::<W>(&self.nats.ports(), Tenant::new("errors"), &1, Lane::DEFAULT)
            .await
            .expect("the submit reaches the queue");
    }

    async fn wait_until_settled(&self) -> Vec<Seen> {
        for _ in 0..2_000 {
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

fn build_engine(scripted: ScriptedRuns, steps: &RecordSteps, live: LaneConfig) -> Engine {
    let backfill = LaneConfig::new(NonZeroU32::MIN, 30 * TICK);
    let mut config = EngineConfig::default();
    for worker in [ScriptedRuns::NAME, SharedRuns::NAME] {
        let live_lane = LaneId::new(worker, Lane::DEFAULT);
        let backfill_lane = LaneId::new(worker, Lane::BACKFILL);
        let on_timeout = match &live.on_timeout {
            Some(lane) => LaneId::new(worker, lane.lane().clone()),
            None => backfill_lane.clone(),
        };
        config = config
            .with_lane(live_lane, live.clone().on_timeout(on_timeout))
            .with_lane(backfill_lane, backfill.clone());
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

fn moved_to_backfill() -> Seen {
    Seen::Failed(NextStep::MoveLane { to: Lane::BACKFILL })
}

fn count_redeliveries(seen: &[Seen]) -> usize {
    seen.iter()
        .filter(|step| matches!(step, Seen::Failed(NextStep::Redeliver { .. })))
        .count()
}

fn find_dead_letter_class(seen: &[Seen]) -> Option<&'static str> {
    match seen.last() {
        Some(Seen::Failed(NextStep::DeadLetter { class, .. })) => Some(class),
        _ => None,
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_run_retries_with_backoff_and_then_finishes() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Fail, Run::Fail, Run::Done]));

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        seen,
        [
            retry_after(1),
            retry_after(10),
            Seen::Finished(Lane::DEFAULT)
        ]
    );
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_run_dead_letters_after_its_last_attempt() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Fail; 5]));

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(seen.len(), 5, "{seen:?}");
    assert_eq!(
        seen[..4],
        [
            retry_after(1),
            retry_after(10),
            retry_after(60),
            retry_after(300)
        ]
    );
    assert_eq!(find_dead_letter_class(&seen), Some("failed"), "{seen:?}");
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_permanent_error_dead_letters_at_once() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::FailForGood]));

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(find_dead_letter_class(&seen), Some("permanent"));
}

#[tokio::test(start_paused = true)]
async fn a_deferred_run_uses_no_attempt() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Defer; 6]));

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(count_redeliveries(&seen), 6, "{seen:?}");
    assert_eq!(
        seen.last(),
        Some(&Seen::Finished(Lane::DEFAULT)),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_task_older_than_its_max_age_dead_letters_as_expired() {
    let mut live = LaneConfig::new(NonZeroU32::MIN, 3 * TICK);
    live.max_age = 5 * TICK;
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Defer; 20]).live_lane(live));

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(find_dead_letter_class(&seen), Some("expired"), "{seen:?}");
    assert!(count_redeliveries(&seen) < 20, "{seen:?}");
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_task_delivered_too_often_dead_letters_as_poison() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::DeferBriefly; MAX_DELIVERIES + 1]));

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        count_redeliveries(&seen),
        MAX_DELIVERIES,
        "{:?}",
        seen.last()
    );
    assert_eq!(find_dead_letter_class(&seen), Some("poison"));
    assert_eq!(cluster.count_runs(), MAX_DELIVERIES);
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_throttled_run_pauses_its_lane_and_then_finishes() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Throttle, Run::Done]));

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        seen,
        [
            Seen::Failed(NextStep::PauseLane { after: 3 * TICK }),
            Seen::Finished(Lane::DEFAULT),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_endless_throttle_pauses_the_lane_for_at_most_its_max_age() {
    let mut live = LaneConfig::new(NonZeroU32::MIN, 3 * TICK);
    live.max_age = 5 * TICK;
    let cluster =
        Cluster::start_one_pod(Setup::runs(&[Run::ThrottleForever, Run::Done]).live_lane(live));

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        seen.first(),
        Some(&Seen::Failed(NextStep::PauseLane { after: 5 * TICK })),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_past_the_lane_timeout_moves_to_the_on_timeout_lane() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Stall, Run::Done]));

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(seen, [moved_to_backfill(), Seen::Finished(Lane::BACKFILL)]);
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_moved_shared_task_leaves_no_progress_behind() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Stall, Run::Done]));

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(seen, [moved_to_backfill(), Seen::Finished(Lane::BACKFILL)]);
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_moved_exclusive_task_keeps_its_attempts() {
    check_a_moved_task_keeps_its_attempts::<ScriptedRuns>().await;
}

#[tokio::test(start_paused = true)]
async fn a_moved_shared_task_keeps_its_attempts() {
    check_a_moved_task_keeps_its_attempts::<SharedRuns>().await;
}

async fn check_a_moved_task_keeps_its_attempts<W: Worker<Input = u64>>() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Stall, Run::Fail, Run::Done]));

    cluster.submit::<W>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        seen,
        [
            moved_to_backfill(),
            retry_after(10),
            Seen::Finished(Lane::BACKFILL)
        ]
    );
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_cycle_of_timeout_lanes_ends_in_a_dead_letter() {
    let live = LaneConfig::new(NonZeroU32::MIN, 3 * TICK)
        .on_timeout(LaneId::new(SharedRuns::NAME, Lane::DEFAULT));
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Stall; 10]).live_lane(live));

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    let moved_to_live = Seen::Failed(NextStep::MoveLane { to: Lane::DEFAULT });
    assert_eq!(
        seen[..4],
        [
            moved_to_live.clone(),
            moved_to_live.clone(),
            moved_to_live.clone(),
            moved_to_live
        ]
    );
    assert_eq!(find_dead_letter_class(&seen), Some("failed"), "{seen:?}");
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_move_that_fails_to_publish_moves_on_the_next_delivery() {
    let cluster = Cluster::start_one_pod(
        Setup::runs(&[Run::Stall, Run::Stall, Run::Done]).break_ports(|ports| Ports {
            queue: Arc::new(FailFirstMove {
                queue: ports.queue.clone(),
                failed: AtomicBool::new(false),
            }),
            ..ports
        }),
    );

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(seen, [moved_to_backfill(), Seen::Finished(Lane::BACKFILL)]);
    assert_eq!(cluster.count_runs(), 3);
    assert_eq!(cluster.find_tasks_with_progress().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_finished_run_settles_when_its_progress_is_unreadable() {
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Fail, Run::Done]).break_ports(
        |ports| Ports {
            progress: Arc::new(FailEveryRead(ports.progress.clone())),
            ..ports
        },
    ));

    cluster.submit::<ScriptedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(seen, [retry_after(1), Seen::Finished(Lane::DEFAULT)]);
    assert_eq!(cluster.count_runs(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failed_run_settles_when_its_progress_is_unreadable() {
    let cluster = Cluster::start_one_pod(
        Setup::runs(&[Run::Fail, Run::Fail, Run::Done]).break_ports(|ports| Ports {
            progress: Arc::new(FailEveryRead(ports.progress.clone())),
            ..ports
        }),
    );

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
async fn a_shared_run_longer_than_the_ack_wait_runs_once() {
    let two_slots = NonZeroU32::new(2).unwrap_or(NonZeroU32::MIN);
    let live = LaneConfig::new(two_slots, 30 * TICK);
    let cluster = Cluster::start_one_pod(Setup::runs(&[Run::Stall]).live_lane(live));

    cluster.submit::<SharedRuns>().await;
    let seen = cluster.wait_until_settled().await;

    assert!(10 * TICK > cluster.nats.ack_wait());
    assert_eq!(seen, [Seen::Finished(Lane::DEFAULT)]);
    assert_eq!(cluster.count_runs(), 1);
}
