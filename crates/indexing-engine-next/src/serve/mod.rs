mod leases;
mod reconcilers;
mod run_task;
mod schedule;
mod submit;
mod timers;
mod triggers;

pub use submit::SubmitTask;

pub(crate) use triggers::list_event_sources;

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::{JoinError, JoinSet};

use crate::builder::Engine;
use crate::config::LaneConfig;
use crate::event::{EngineEvent, Failure, LaneEvent, LaneStep, TaskStep};
use crate::lane::LaneId;
use crate::task::TaskMessage;
use crate::worker::Pools;
use leases::Leases;

const PULL_RETRY: Duration = Duration::from_secs(1);

struct Runner {
    engine: Engine,
    pools: Arc<Pools>,
    leases: Leases,
    paused_lanes: Mutex<HashMap<LaneId, SystemTime>>,
}

impl Engine {
    pub async fn serve(&self, shutdown: impl Future<Output = ()> + Send) -> anyhow::Result<()> {
        let queue = Arc::clone(&self.backend.queue);
        let (stop_tx, stop_rx) = watch::channel(false);
        let serving = self.serve_until_stopped(stop_rx);
        tokio::pin!(serving);
        tokio::pin!(shutdown);
        let closed = queue.wait_until_closed();
        tokio::pin!(closed);

        tokio::select! {
            () = &mut serving => Ok(()),
            error = &mut closed => Err(error),
            () = &mut shutdown => {
                let _ = stop_tx.send(true);
                tokio::select! {
                    () = &mut serving => Ok(()),
                    error = &mut closed => Err(error),
                }
            }
        }
    }

    async fn serve_until_stopped(&self, stop: watch::Receiver<bool>) {
        let mut stopped = stop.clone();
        let lanes = serve_lanes(self, stop.clone());
        let triggers = async {
            if self.config.planner {
                tokio::join!(
                    self.serve_triggers(stop.clone()),
                    self.serve_reconcilers(stop.clone())
                );
            }
        };
        tokio::join!(lanes, triggers, wait_for_stop(&mut stopped));
    }
}

async fn serve_lanes(engine: &Engine, stop: watch::Receiver<bool>) {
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

    while !*stop.borrow() {
        let free = take_free_slots(&slots);
        if free.is_empty() {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                Some(joined) = runs.join_next() => resume_if_panicked(joined),
                _freed = slots.acquire() => {}
            }
            continue;
        }

        let now = runner.engine.backend.clock.now().await;
        if let Some(paused) = runner.find_pause(&lane, now) {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                () = runner.engine.backend.clock.sleep(paused) => {}
            }
            continue;
        }

        let deliveries = match runner.engine.backend.queue.pull(&lane, free.len()).await {
            Ok(deliveries) => deliveries,
            Err(error) => {
                let pull_failed = LaneEvent {
                    at: now,
                    lane: lane.clone(),
                    step: LaneStep::PullFailed(Failure::new("pull_failed", error)),
                };
                runner
                    .engine
                    .observer
                    .observe(&EngineEvent::Lane(pull_failed));
                tokio::select! {
                    biased;
                    () = wait_for_stop(&mut stop) => break,
                    () = runner.engine.backend.clock.sleep(PULL_RETRY) => {}
                }
                continue;
            }
        };

        if deliveries.is_empty() {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                Some(joined) = runs.join_next() => resume_if_panicked(joined),
                () = runner.engine.backend.queue.wait_for_ready(&lane) => {}
            }
            continue;
        }

        for (delivery, slot) in deliveries.into_iter().zip(free) {
            let delivered = EngineEvent::of_task(&delivery.message, now, TaskStep::Delivered);
            runner.engine.observer.observe(&delivered);
            let run = Arc::clone(&runner).run_delivered_task(delivery, Arc::clone(&config), slot);
            runs.spawn(run);
        }
    }

    while let Some(joined) = runs.join_next().await {
        resume_if_panicked(joined);
    }
}

pub(super) async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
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

pub(crate) fn resume_if_panicked(joined: Result<(), JoinError>) {
    if let Err(error) = joined
        && error.is_panic()
    {
        std::panic::resume_unwind(error.into_panic());
    }
}
