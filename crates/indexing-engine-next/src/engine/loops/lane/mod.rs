mod leases;
mod pools;
mod run_task;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::{JoinError, JoinSet};

use crate::api::Failure;
use crate::api::config::LaneConfig;
use crate::api::lane::LaneId;
use crate::api::worker::PoolAccess;
use crate::engine::Engine;
use crate::engine::schedule::wait_for_stop;
use crate::ports::observer::{EngineEvent, LaneEvent, LaneStep, TaskStep};
use crate::ports::queue::TaskMessage;

use leases::Leases;
use pools::Pools;

const PULL_RETRY: Duration = Duration::from_secs(1);

struct Runner {
    engine: Engine,
    pools: Arc<dyn PoolAccess>,
    leases: Leases,
    paused_lanes: Mutex<HashMap<LaneId, SystemTime>>,
}

pub(super) async fn serve_lanes(engine: &Engine, stop: watch::Receiver<bool>) {
    let pools = Pools::new(
        engine.registry.list_registered_pools().clone(),
        engine.config.pools.clone(),
        Arc::clone(&engine.backend.clock),
    );
    let leases = Leases::new(
        &engine.backend,
        Arc::clone(&engine.observer),
        engine.holder.clone(),
        engine.backend.lease_rules,
    );
    let runner = Arc::new(Runner {
        engine: engine.clone(),
        pools: Arc::new(pools),
        leases,
        paused_lanes: Mutex::new(HashMap::new()),
    });

    let mut lanes = JoinSet::new();
    for (lane, config) in &engine.config.lanes {
        lanes.spawn(serve_lane(
            Arc::clone(&runner),
            lane.clone(),
            Arc::new(config.clone()),
            stop.clone(),
        ));
    }
    while let Some(joined) = lanes.join_next().await {
        resume_if_panicked(joined);
    }
}

async fn serve_lane(
    runner: Arc<Runner>,
    lane: LaneId,
    config: Arc<LaneConfig>,
    mut stop: watch::Receiver<bool>,
) {
    let slot_count = usize::try_from(config.slots.get()).unwrap_or(Semaphore::MAX_PERMITS);
    let slots = Arc::new(Semaphore::new(slot_count));
    let mut runs = JoinSet::new();

    while !*stop.borrow() && step_lane(&runner, &lane, &config, &slots, &mut runs, &mut stop).await
    {
    }

    while let Some(joined) = runs.join_next().await {
        resume_if_panicked(joined);
    }
}

async fn step_lane(
    runner: &Arc<Runner>,
    lane: &LaneId,
    config: &Arc<LaneConfig>,
    slots: &Arc<Semaphore>,
    runs: &mut JoinSet<()>,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    let free = take_free_slots(slots);
    if free.is_empty() {
        return wait_for_free_slot(slots, runs, stop).await;
    }

    let now = runner.engine.backend.clock.now().await;
    if let Some(paused) = runner.find_pause(lane, now) {
        return sleep_or_stop(runner, paused, stop).await;
    }

    let deliveries = match runner.engine.backend.queue.pull(lane, free.len()).await {
        Ok(deliveries) => deliveries,
        Err(error) => {
            observe_pull_failure(runner, lane, now, error);
            return sleep_or_stop(runner, PULL_RETRY, stop).await;
        }
    };

    if deliveries.is_empty() {
        return wait_for_ready_task(runner, lane, runs, stop).await;
    }

    for (delivery, slot) in deliveries.into_iter().zip(free) {
        let delivered = EngineEvent::of_task(&delivery.message, now, TaskStep::Delivered);
        runner.engine.observer.observe(&delivered);
        let run = Arc::clone(runner).run_delivered_task(delivery, Arc::clone(config), slot);
        runs.spawn(run);
    }
    true
}

async fn wait_for_free_slot(
    slots: &Semaphore,
    runs: &mut JoinSet<()>,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_stop(stop) => false,
        Some(joined) = runs.join_next() => {
            resume_if_panicked(joined);
            true
        }
        _freed = slots.acquire() => true,
    }
}

async fn sleep_or_stop(
    runner: &Runner,
    duration: Duration,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_stop(stop) => false,
        () = runner.engine.backend.clock.sleep(duration) => true,
    }
}

async fn wait_for_ready_task(
    runner: &Runner,
    lane: &LaneId,
    runs: &mut JoinSet<()>,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_stop(stop) => false,
        Some(joined) = runs.join_next() => {
            resume_if_panicked(joined);
            true
        }
        () = runner.engine.backend.queue.wait_for_ready(lane) => true,
    }
}

fn observe_pull_failure(runner: &Runner, lane: &LaneId, at: SystemTime, error: anyhow::Error) {
    let pull_failed = LaneEvent {
        at,
        lane: lane.clone(),
        step: LaneStep::PullFailed(Failure::new("pull_failed", error)),
    };
    runner
        .engine
        .observer
        .observe(&EngineEvent::Lane(pull_failed));
}

fn take_free_slots(slots: &Arc<Semaphore>) -> Vec<OwnedSemaphorePermit> {
    let mut free = Vec::new();
    while let Ok(slot) = Arc::clone(slots).try_acquire_owned() {
        free.push(slot);
    }
    free
}

impl Runner {
    fn pause_lane(&self, message: &TaskMessage, until: SystemTime) {
        let lane = LaneId::new(message.worker.clone(), message.lane.clone());
        self.paused_lanes.lock().insert(lane, until);
    }

    fn find_pause(&self, lane: &LaneId, now: SystemTime) -> Option<Duration> {
        let mut paused_lanes = self.paused_lanes.lock();
        let until = *paused_lanes.get(lane)?;

        let left = until.duration_since(now).unwrap_or_default();
        if left.is_zero() {
            paused_lanes.remove(lane);
            return None;
        }
        Some(left)
    }
}

fn resume_if_panicked(joined: Result<(), JoinError>) {
    if let Err(error) = joined
        && error.is_panic()
    {
        std::panic::resume_unwind(error.into_panic());
    }
}
