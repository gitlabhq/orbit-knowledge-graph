mod leases;
mod pools;
mod run_task;

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::FutureExt;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::{JoinError, JoinSet};

use crate::api::Failure;
use crate::api::config::LaneConfig;
use crate::api::lane::LaneId;
use crate::api::worker::Permit;
use crate::engine::schedule::{elapsed_since, remaining_until, wait_for_stop};
use crate::engine::{Engine, Telemetry, describe_panic};
use crate::ports::queue::TaskMessage;

use leases::Leases;
use pools::Pools;

const PULL_RETRY: Duration = Duration::from_secs(1);
const MAX_LANE_RESTART_BACKOFF: Duration = Duration::from_secs(30);

struct Runner {
    engine: Engine,
    pools: Arc<Pools>,
    leases: Leases,
    paused_lanes: Mutex<HashMap<LaneId, SystemTime>>,
}

pub(super) async fn serve_lanes(engine: &Engine, stop: watch::Receiver<bool>) {
    let pools = Pools::new(
        engine.registry.list_registered_pools().clone(),
        engine.config.pools.clone(),
        &engine.backend,
        engine.telemetry.clone(),
        engine.holder.clone(),
    );
    let leases = Leases::new(
        &engine.backend,
        engine.telemetry.clone(),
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
        lanes.spawn(run_lane_until_stopped(
            Arc::clone(&runner),
            lane.clone(),
            Arc::new(config.clone()),
            stop.clone(),
        ));
    }
    while let Some(joined) = lanes.join_next().await {
        log_joined_lane(joined);
    }
    runner.pools.drain_releases().await;
}

async fn run_lane_until_stopped(
    runner: Arc<Runner>,
    lane: LaneId,
    config: Arc<LaneConfig>,
    mut stop: watch::Receiver<bool>,
) {
    let mut restart_delay = PULL_RETRY;
    while !*stop.borrow() {
        let started = runner.engine.backend.clock.now().await;
        let outcome = AssertUnwindSafe(serve_lane(
            Arc::clone(&runner),
            lane.clone(),
            Arc::clone(&config),
            stop.clone(),
        ))
        .catch_unwind()
        .await;
        let Err(payload) = outcome else {
            return;
        };
        let now = runner.engine.backend.clock.now().await;
        if elapsed_since(started, now) >= MAX_LANE_RESTART_BACKOFF {
            restart_delay = PULL_RETRY;
        }
        let message = describe_panic(payload);
        let failure = Failure::new("lane_panicked", message);
        runner
            .engine
            .telemetry
            .record_lane_panicked(&lane, &failure);
        tokio::select! {
            biased;
            () = wait_for_stop(&mut stop) => return,
            () = runner.engine.backend.clock.sleep(restart_delay) => {}
        }
        restart_delay = restart_delay
            .saturating_mul(2)
            .min(MAX_LANE_RESTART_BACKOFF);
    }
}

async fn serve_lane(
    runner: Arc<Runner>,
    lane: LaneId,
    config: Arc<LaneConfig>,
    mut stop: watch::Receiver<bool>,
) {
    let slot_count = usize::try_from(config.slots.get()).unwrap_or(Semaphore::MAX_PERMITS);
    orbit_log_fields::info!(
        safe(TASK) = lane.worker(),
        safe(LANE) = lane.lane().as_str(),
        safe(CONCURRENCY) = slot_count,
        "a lane loop started"
    );
    let slots = Arc::new(Semaphore::new(slot_count));
    let mut runs = JoinSet::new();

    while !*stop.borrow() {
        let free = take_free_slots(&slots);
        if free.is_empty() {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                Some(joined) = runs.join_next() => log_joined_task(joined, &lane),
                _freed = slots.acquire() => {}
            }
            continue;
        }

        let clock = runner.engine.backend.clock.as_ref();
        let now = clock.now().await;
        if let Some(paused) = runner.find_pause(&lane, now) {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                () = clock.sleep(paused) => {}
            }
            continue;
        }

        let deliveries = match runner.engine.backend.queue.pull(&lane, free.len()).await {
            Ok(deliveries) => deliveries,
            Err(error) => {
                let failure = Failure::new("pull_failed", error);
                runner
                    .engine
                    .telemetry
                    .record_lane_pull_failed(&lane, &failure);
                tokio::select! {
                    biased;
                    () = wait_for_stop(&mut stop) => break,
                    () = clock.sleep(PULL_RETRY) => {}
                }
                continue;
            }
        };

        if deliveries.is_empty() {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                Some(joined) = runs.join_next() => log_joined_task(joined, &lane),
                () = runner.engine.backend.queue.wait_for_ready(&lane) => {}
            }
            continue;
        }

        for (delivery, slot) in deliveries.into_iter().zip(free) {
            runner
                .engine
                .telemetry
                .record_task_delivered(&delivery.message);
            let slot = observe_lane_slot(slot, &lane, &runner.engine.telemetry);
            let run = Arc::clone(&runner).run_delivered_task(delivery, Arc::clone(&config), slot);
            runs.spawn(run);
        }
    }

    if !runs.is_empty() {
        orbit_log_fields::info!(
            safe(TASK) = lane.worker(),
            safe(LANE) = lane.lane().as_str(),
            safe(COUNT) = runs.len(),
            "a lane loop is draining in-flight tasks"
        );
    }
    while let Some(joined) = runs.join_next().await {
        log_joined_task(joined, &lane);
    }
}

fn observe_lane_slot(slot: OwnedSemaphorePermit, lane: &LaneId, telemetry: &Telemetry) -> Permit {
    telemetry.record_slot_delta(lane, 1);
    let lane = lane.clone();
    let telemetry = telemetry.clone();
    Permit::from_release(move || {
        drop(slot);
        telemetry.record_slot_delta(&lane, -1);
    })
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
        let Some(left) = remaining_until(until, now) else {
            paused_lanes.remove(lane);
            return None;
        };
        Some(left)
    }
}

fn log_joined_task(joined: Result<(), JoinError>, lane: &LaneId) {
    if let Err(error) = joined
        && error.is_panic()
    {
        let message = describe_panic(error.into_panic());
        orbit_log_fields::error!(
            safe(TASK) = lane.worker(),
            safe(LANE) = lane.lane().as_str(),
            safe(ERROR_TYPE) = "task_panicked",
            expanded(ERROR_MESSAGE) = message.as_str(),
            "a lane task panicked"
        );
    }
}

fn log_joined_lane(joined: Result<(), JoinError>) {
    if let Err(error) = joined
        && error.is_panic()
    {
        let message = describe_panic(error.into_panic());
        orbit_log_fields::error!(
            safe(ERROR_TYPE) = "lane_supervisor_panicked",
            expanded(ERROR_MESSAGE) = message.as_str(),
            "a lane supervisor panicked"
        );
    }
}
