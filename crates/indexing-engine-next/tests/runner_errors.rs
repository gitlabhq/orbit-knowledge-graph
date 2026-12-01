use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::lease::{HolderId, LeaseRules};
use indexing_engine_next::prelude::*;
use indexing_engine_next::task::TaskId;
use indexing_engine_next::testkit::simulation::SimulatedNats;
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

#[derive(Clone, Copy)]
enum Run {
    Done,
    Fail,
    FailForGood,
    Defer,
    Throttle,
    Stall,
}

#[derive(Clone, Default)]
struct ScriptedRuns(Arc<Mutex<VecDeque<Run>>>);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Seen {
    Failed(NextStep),
    Finished(Lane),
}

#[derive(Clone, Default)]
struct RecordSteps {
    seen: Arc<Mutex<Vec<Seen>>>,
    task: Arc<Mutex<Option<TaskId>>>,
}

struct Cluster {
    nats: SimulatedNats,
    engine: Arc<Engine>,
    steps: RecordSteps,
}

#[async_trait]
impl Worker for ScriptedRuns {
    const NAME: &'static str = "errors.scripted";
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
        let run = self.0.lock().pop_front().unwrap_or(Run::Done);

        match run {
            Run::Done => Ok(Outcome::done(())),
            Run::Fail => Err(anyhow!("the source timed out").into()),
            Run::FailForGood => Err(TaskError::permanent(anyhow!("the input is malformed"))),
            Run::Defer => Err(TaskError::defer(TICK, "the input is not ready")),
            Run::Throttle => Err(TaskError::throttle(3 * TICK, "the source pushes back")),
            Run::Stall => {
                tokio::time::sleep(10 * TICK).await;
                Ok(Outcome::done(()))
            }
        }
    }
}

impl Observer for RecordSteps {
    fn observe(&self, event: &EngineEvent) {
        let EngineEvent::Task(event) = event else {
            return;
        };

        let seen = match &event.step {
            TaskStep::Failed { next, .. } => Seen::Failed(next.clone()),
            TaskStep::Finished { .. } => Seen::Finished(event.task.lane.clone()),
            _ => return,
        };
        self.task.lock().get_or_insert(event.task.id);
        self.seen.lock().push(seen);
    }
}

impl Cluster {
    fn start_one_pod(runs: &[Run]) -> Self {
        let nats = SimulatedNats::default();
        let steps = RecordSteps::default();
        let scripted = ScriptedRuns(Arc::new(Mutex::new(runs.iter().copied().collect())));
        let engine = Arc::new(build_engine(scripted, &steps));

        let serving = Arc::clone(&engine);
        let ports = nats.ports();
        tokio::spawn(async move { serving.serve(ports, HolderId::new("p1"), RULES).await });

        Self {
            nats,
            engine,
            steps,
        }
    }

    async fn submit(&self) {
        self.engine
            .submit::<ScriptedRuns>(&self.nats.ports(), Tenant::new("errors"), &1, Lane::DEFAULT)
            .await
            .expect("the submit reaches the queue");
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

    async fn read_progress_of_the_task(&self) -> bool {
        let task = self.steps.task.lock().expect("the task reported a step");
        let entry = self.nats.ports().progress.read(&task).await;
        entry.expect("the store reads the progress").value.is_some()
    }
}

fn build_engine(scripted: ScriptedRuns, steps: &RecordSteps) -> Engine {
    let slots = NonZeroU32::new(1).unwrap_or(NonZeroU32::MIN);
    let live = LaneId::new(ScriptedRuns::NAME, Lane::DEFAULT);
    let backfill = LaneId::new(ScriptedRuns::NAME, Lane::BACKFILL);
    let config = EngineConfig::default()
        .with_lane(
            live,
            LaneConfig::new(slots, 3 * TICK).on_timeout(backfill.clone()),
        )
        .with_lane(backfill, LaneConfig::new(slots, 30 * TICK));

    let steps = steps.clone();
    Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(scripted);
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

#[tokio::test(start_paused = true)]
async fn a_failed_run_retries_with_backoff_and_then_finishes() {
    let cluster = Cluster::start_one_pod(&[Run::Fail, Run::Fail, Run::Done]);

    cluster.submit().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        seen,
        [
            retry_after(1),
            retry_after(10),
            Seen::Finished(Lane::DEFAULT)
        ]
    );
    assert!(
        !cluster.read_progress_of_the_task().await,
        "a finished task leaves no progress behind"
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_dead_letters_after_its_last_attempt() {
    let cluster = Cluster::start_one_pod(&[Run::Fail; 5]);

    cluster.submit().await;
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
    assert!(
        matches!(
            &seen[4],
            Seen::Failed(NextStep::DeadLetter {
                class: "failed",
                ..
            })
        ),
        "{seen:?}"
    );
    assert!(
        !cluster.read_progress_of_the_task().await,
        "a dead letter leaves no progress behind"
    );
}

#[tokio::test(start_paused = true)]
async fn a_permanent_error_dead_letters_at_once() {
    let cluster = Cluster::start_one_pod(&[Run::FailForGood]);

    cluster.submit().await;
    let seen = cluster.wait_until_settled().await;

    assert!(
        matches!(
            &seen[..],
            [Seen::Failed(NextStep::DeadLetter {
                class: "permanent",
                ..
            })]
        ),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_deferred_run_uses_no_attempt() {
    let cluster = Cluster::start_one_pod(&[Run::Defer; 6]);

    cluster.submit().await;
    let seen = cluster.wait_until_settled().await;

    let redeliveries = seen
        .iter()
        .filter(|step| matches!(step, Seen::Failed(NextStep::Redeliver { .. })))
        .count();
    assert_eq!(redeliveries, 6, "{seen:?}");
    assert_eq!(
        seen.last(),
        Some(&Seen::Finished(Lane::DEFAULT)),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_throttled_run_pauses_its_lane_and_then_finishes() {
    let cluster = Cluster::start_one_pod(&[Run::Throttle, Run::Done]);

    cluster.submit().await;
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
async fn a_run_past_the_lane_timeout_moves_to_the_on_timeout_lane() {
    let cluster = Cluster::start_one_pod(&[Run::Stall, Run::Done]);

    cluster.submit().await;
    let seen = cluster.wait_until_settled().await;

    assert_eq!(
        seen,
        [
            Seen::Failed(NextStep::MoveLane { to: Lane::BACKFILL }),
            Seen::Finished(Lane::BACKFILL),
        ]
    );
}
