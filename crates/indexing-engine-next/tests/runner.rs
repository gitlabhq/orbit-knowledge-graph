mod support;

use std::sync::Arc;
use std::time::Duration;

use indexing_engine_next::backend::WorkerKey;
use indexing_engine_next::event::{EngineEvent, Observer, TaskStep};
use indexing_engine_next::lease::{Fence, Lease};
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::{Engine, EngineConfig, LaneId, Worker};
use indexing_engine_next::{Lane, LaneConfig};
use parking_lot::Mutex;

use support::{ExclusivePlanner, ExclusiveWorker, HOUR, Run, SECOND, events, nonzero, task_key};

#[derive(Clone, Default)]
struct RecordRuns {
    fences: Arc<Mutex<Vec<Fence>>>,
    waits: Arc<Mutex<Vec<Duration>>>,
    give_backs: Arc<Mutex<usize>>,
}

impl Observer for RecordRuns {
    fn observe(&self, event: &EngineEvent) {
        let EngineEvent::Task(event) = event else {
            return;
        };
        match &event.step {
            TaskStep::LeaseAcquired(hold) => self.fences.lock().push(hold.fence()),
            TaskStep::Started { waited, .. } => self.waits.lock().push(*waited),
            TaskStep::GivenBack { .. } => *self.give_backs.lock() += 1,
            _ => {}
        }
    }
}

fn exclusive_flow(slots: u32, worker: ExclusiveWorker, runs: &RecordRuns) -> Testkit {
    let lane = LaneConfig::new(nonzero(slots), HOUR);
    let runs = runs.clone();
    Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT), lane),
            )
            .observer(runs)
            .module(|engine| {
                engine.worker(worker).planner(ExclusivePlanner::default());
            }),
    )
}

#[tokio::test(start_paused = true)]
async fn each_run_of_a_key_gets_a_higher_fence_even_after_a_wipe() {
    let runs = RecordRuns::default();
    let kit = exclusive_flow(1, ExclusiveWorker::default(), &runs);

    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;
    tokio::time::sleep(SECOND).await;
    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;
    tokio::time::sleep(SECOND).await;
    kit.wipe();
    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;

    let fences = runs.fences.lock().clone();
    assert_eq!(fences.len(), 3, "{fences:?}");
    assert!(
        fences.windows(2).all(|pair| pair[0] < pair[1]),
        "the fences {fences:?} must rise from run to run"
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_fences_above_the_last_released_fence_and_releases_its_own() {
    let runs = RecordRuns::default();
    let kit = exclusive_flow(1, ExclusiveWorker::default(), &runs);
    let leases = kit.backend().leases;
    let key = WorkerKey {
        worker: "exclusive.worker".to_owned(),
        key: task_key(1),
    };
    let ahead_of_every_clock = Lease::Released {
        fence: Fence::new(u64::MAX / 2),
    };
    let empty = leases.read(&key).await.expect("the store reads the key");
    let seeded = leases.write(&key, empty.revision, &ahead_of_every_clock);
    seeded.await.expect("the store takes the released lease");

    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;
    let after = leases.read(&key).await.expect("the store reads the key");

    let fences = runs.fences.lock().clone();
    assert_eq!(fences, [Fence::new(u64::MAX / 2 + 1)]);
    assert_eq!(after.value, Some(Lease::Released { fence: fences[0] }));
}

#[tokio::test(start_paused = true)]
async fn a_started_task_reports_how_long_it_waited_since_its_submit() {
    let runs = RecordRuns::default();
    let worker = ExclusiveWorker::default().runs(1, [Run::Sleep(60 * SECOND)]);
    let kit = exclusive_flow(1, worker, &runs);

    kit.fire::<ExclusivePlanner>(events([1])).await;
    tokio::time::sleep(20 * SECOND).await;
    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(*runs.waits.lock(), [Duration::ZERO, 40 * SECOND]);
}

#[tokio::test(start_paused = true)]
async fn a_run_reports_one_wait_when_it_starts_even_after_a_give_back() {
    let runs = RecordRuns::default();
    let worker = ExclusiveWorker::default().runs(1, [Run::Sleep(60 * SECOND)]);
    let kit = exclusive_flow(2, worker, &runs);

    kit.fire::<ExclusivePlanner>(events([1])).await;
    tokio::time::sleep(20 * SECOND).await;
    kit.fire::<ExclusivePlanner>(events([1])).await;
    kit.run_until_idle().await;

    let waits = runs.waits.lock().clone();
    assert!(
        *runs.give_backs.lock() >= 1,
        "the second run found the lease busy"
    );
    assert_eq!(waits.len(), 2, "each run reports one wait: {waits:?}");
    assert!(
        waits[1] >= 40 * SECOND,
        "the second run waits for the lease: {waits:?}"
    );
}
