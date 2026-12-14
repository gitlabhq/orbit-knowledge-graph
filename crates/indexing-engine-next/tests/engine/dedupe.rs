use std::sync::Arc;
use std::time::Duration;

use crate::support::{
    ExclusivePlanner, ExclusiveWorker, MINUTE, Run, RunningEngine, SECOND, TestPlanner, TestWorker,
    events, manual, nonzero, task_key, tenant,
};
use indexing_engine_next::backend::WorkerKey;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{Engine, EngineConfig, LaneId, TaskError, Worker};
use indexing_engine_next::{Lane, LaneConfig};
use tokio::sync::Notify;

#[tokio::test(start_paused = true)]
async fn many_submits_for_one_key_before_it_starts_give_one_task() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default());
    }));

    kit.fire::<TestPlanner>(events([1, 1])).await;
    kit.fire::<TestPlanner>(events([1])).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 already pending",
            "0s test.worker/default task:1 already pending",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 done",
        ]
    );
    let job = kit.last_job::<TestWorker>(&tenant(), &task_key(1)).unwrap();
    assert!(job.is_done(), "{job:?}");
    assert_eq!(job.count_tasks(), 1);
}

#[tokio::test(start_paused = true)]
async fn many_manual_requests_for_one_key_give_one_run() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_keys([1]));
    }));

    for _ in 0..3 {
        kit.fire::<TestPlanner>(manual([1])).await;
    }
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 already pending",
            "0s test.worker/default task:1 already pending",
            "0s test.worker/default task:1 started attempt 1",
            "0s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_submit_while_the_task_runs_queues_one_more_task() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default().runs(1, [Run::Sleep(5 * SECOND)]))
            .planner(TestPlanner::default());
    }));
    kit.fire::<TestPlanner>(events([1])).await;

    let submit_again = async {
        tokio::time::sleep(SECOND).await;
        kit.fire::<TestPlanner>(events([1])).await;
    };
    tokio::join!(kit.run_until_idle(), submit_again);

    assert_eq!(
        kit.timeline(),
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:1 started attempt 1",
            "1s test.worker/default task:1 submitted",
            "5s test.worker/default task:1 done",
            "5s test.worker/default task:1 started attempt 1",
            "5s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn two_runs_of_an_exclusive_key_never_overlap_but_other_keys_run_beside_it() {
    let two_slots = LaneConfig::new(nonzero(2), MINUTE);
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT), two_slots),
            )
            .module(|engine| {
                engine
                    .worker(ExclusiveWorker::default().runs(1, [Run::Sleep(5 * SECOND)]))
                    .planner(ExclusivePlanner::default());
            }),
    );
    kit.fire::<ExclusivePlanner>(events([1])).await;

    let submit_again = async {
        tokio::time::sleep(SECOND).await;
        kit.fire::<ExclusivePlanner>(events([1, 2])).await;
    };
    tokio::join!(kit.run_until_idle(), submit_again);

    assert_eq!(
        kit.timeline(),
        [
            "0s exclusive.worker/default task:1 submitted",
            "0s exclusive.worker/default task:1 started attempt 1",
            "1s exclusive.worker/default task:1 submitted",
            "1s exclusive.worker/default task:2 submitted",
            "1s exclusive.worker/default task:2 started attempt 1",
            "1s exclusive.worker/default task:2 done",
            "5s exclusive.worker/default task:1 done",
            "21s exclusive.worker/default task:1 started attempt 1",
            "21s exclusive.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_redelivered_task_does_not_clear_a_newer_pending_task() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let started_first = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let finished_second_attempt = Arc::new(Notify::new());
    let lane = LaneId::new(GateWorker::NAME, Lane::DEFAULT);
    let config = EngineConfig::default().with_lane(lane, LaneConfig::new(nonzero(1), MINUTE));
    let engine = Engine::builder()
        .config(config)
        .module(|module| {
            module.worker(GateWorker {
                started_first: Arc::clone(&started_first),
                release_first: Arc::clone(&release_first),
                finished_second_attempt: Arc::clone(&finished_second_attempt),
                attempts: parking_lot::Mutex::new(0),
            });
        })
        .build(backend.clone())
        .expect("the engine builds");

    let first_task = engine
        .submit::<GateWorker>(tenant(), 1)
        .await
        .expect("the first task submits");
    let serving = RunningEngine::start(engine.clone());

    started_first.notified().await;
    let newer_task = engine
        .submit::<GateWorker>(tenant(), 1)
        .lane(Lane::BACKFILL)
        .await
        .expect("the newer task submits while the first runs");
    assert_ne!(first_task, newer_task);

    release_first.notify_one();
    finished_second_attempt.notified().await;
    serving.stop().await.expect("the engine stops");

    let key = WorkerKey {
        worker: GateWorker::NAME.to_owned(),
        key: task_key(1),
    };
    let pending = backend
        .pending()
        .read(&key)
        .await
        .expect("the pending store reads the key");
    assert_eq!(
        pending.value.map(|message| message.task),
        Some(newer_task),
        "a retry start of an older task must keep the newer pending entry"
    );
    let deduped = engine
        .submit::<GateWorker>(tenant(), 1)
        .await
        .expect("a later submit dedupes against the newer pending task");
    assert_eq!(deduped, newer_task);
}

#[tokio::test(start_paused = true)]
async fn a_given_back_exclusive_task_keeps_its_pending_entry() {
    let two_slots = LaneConfig::new(nonzero(2), MINUTE);
    let kit = Testkit::start(
        Engine::builder()
            .config(
                EngineConfig::default()
                    .with_lane(LaneId::new(ExclusiveWorker::NAME, Lane::DEFAULT), two_slots),
            )
            .module(|engine| {
                engine
                    .worker(ExclusiveWorker::default().runs(1, [Run::Sleep(5 * SECOND)]))
                    .planner(ExclusivePlanner::default());
            }),
    );
    let key = WorkerKey {
        worker: ExclusiveWorker::NAME.to_owned(),
        key: task_key(1),
    };
    kit.fire::<ExclusivePlanner>(events([1])).await;

    let check_after_give_back = async {
        tokio::time::sleep(SECOND).await;
        kit.fire::<ExclusivePlanner>(events([1])).await;
        tokio::time::sleep(SECOND).await;
        let pending = kit
            .backend()
            .pending()
            .read(&key)
            .await
            .expect("the pending store reads the key");
        assert!(
            pending.value.is_some(),
            "a give-back before taking the lease must leave the pending entry in place"
        );
        kit.fire::<ExclusivePlanner>(events([1])).await;
    };
    tokio::join!(kit.run_until_idle(), check_after_give_back);

    assert_eq!(
        kit.timeline(),
        [
            "0s exclusive.worker/default task:1 submitted",
            "0s exclusive.worker/default task:1 started attempt 1",
            "1s exclusive.worker/default task:1 submitted",
            "2s exclusive.worker/default task:1 already pending",
            "5s exclusive.worker/default task:1 done",
            "21s exclusive.worker/default task:1 started attempt 1",
            "21s exclusive.worker/default task:1 done",
        ]
    );
}

struct GateWorker {
    started_first: Arc<Notify>,
    release_first: Arc<Notify>,
    finished_second_attempt: Arc<Notify>,
    attempts: parking_lot::Mutex<u32>,
}

#[async_trait::async_trait]
impl Worker for GateWorker {
    const NAME: &'static str = "gate.worker";
    type Access = indexing_engine_next::Shared;
    type Input = u64;
    type Output = ();

    fn key(input: &u64) -> indexing_engine_next::Key {
        task_key(*input)
    }

    async fn run(
        &self,
        _ctx: &indexing_engine_next::TaskContext<indexing_engine_next::Shared>,
        _input: u64,
    ) -> Result<indexing_engine_next::Outcome<()>, TaskError> {
        let attempt = {
            let mut count = self.attempts.lock();
            *count += 1;
            *count
        };
        if attempt == 1 {
            self.started_first.notify_one();
            self.release_first.notified().await;
            return Err(TaskError::defer(Duration::ZERO, "retry_now"));
        }
        self.finished_second_attempt.notify_one();
        Ok(indexing_engine_next::Outcome::done(()))
    }
}
