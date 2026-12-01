mod run_task;

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};

use crate::builder::{Engine, Registry};
use crate::config::LaneConfig;
use crate::event::{EngineEvent, Failure, LaneEvent, LaneStep, Observer, TaskStep};
use crate::lane::LaneId;
use crate::lease::{HolderId, LeaseRules, Leases};
use crate::ports::Ports;
use crate::task::TaskMessage;
use crate::worker::Pools;

const PULL_RETRY: Duration = Duration::from_secs(1);

struct Runner {
    registry: Arc<Registry>,
    pools: Arc<Pools>,
    ports: Ports,
    observer: Arc<dyn Observer>,
    leases: Leases,
    progress_ack_every: Duration,
    paused_lanes: Mutex<HashMap<LaneId, SystemTime>>,
}

impl Engine {
    pub async fn serve(
        &self,
        ports: Ports,
        holder: HolderId,
        rules: LeaseRules,
    ) -> anyhow::Result<()> {
        let queue = Arc::clone(&ports.queue);
        tokio::select! {
            never = self.serve_until_stopped(ports, holder, rules) => match never {},
            closed = queue.wait_until_closed() => Err(closed),
        }
    }

    async fn serve_until_stopped(
        &self,
        ports: Ports,
        holder: HolderId,
        rules: LeaseRules,
    ) -> Infallible {
        let lanes = serve_lanes(self, ports.clone(), holder, rules);
        let triggers = async {
            if self.config.planner {
                self.serve_triggers(&ports).await;
            }
        };
        tokio::join!(lanes, triggers);
        std::future::pending().await
    }
}

async fn serve_lanes(engine: &Engine, ports: Ports, holder: HolderId, rules: LeaseRules) {
    let observer = Arc::clone(&engine.observer);
    let pools = Pools::new(
        engine.registry.list_registered_pools().clone(),
        engine.config.pools.clone(),
    );
    let runner = Arc::new(Runner {
        registry: Arc::clone(&engine.registry),
        pools: Arc::new(pools),
        leases: Leases::new(&ports, Arc::clone(&observer), holder, rules),
        progress_ack_every: rules.renew_every,
        ports,
        observer,
        paused_lanes: Mutex::new(HashMap::new()),
    });

    let mut lanes = JoinSet::new();
    for (lane, config) in &engine.config.lanes {
        lanes.spawn(serve_lane(
            Arc::clone(&runner),
            lane.clone(),
            Arc::new(config.clone()),
        ));
    }
    while let Some(joined) = lanes.join_next().await {
        resume_if_panicked(joined);
    }
}

async fn serve_lane(runner: Arc<Runner>, lane: LaneId, config: Arc<LaneConfig>) {
    let slot_count = usize::try_from(config.slots.get()).unwrap_or(Semaphore::MAX_PERMITS);
    let slots = Arc::new(Semaphore::new(slot_count));
    let mut runs = JoinSet::new();
    loop {
        let free = take_free_slots(&slots);
        if free.is_empty() {
            tokio::select! {
                biased;
                Some(joined) = runs.join_next() => resume_if_panicked(joined),
                _freed = slots.acquire() => {}
            }
            continue;
        }

        let now = runner.ports.clock.now().await;
        if let Some(paused) = runner.find_pause(&lane, now) {
            runner.ports.clock.sleep(paused).await;
            continue;
        }

        let deliveries = match runner.ports.queue.pull(&lane, free.len()).await {
            Ok(deliveries) => deliveries,
            Err(error) => {
                let pull_failed = LaneEvent {
                    at: now,
                    lane: lane.clone(),
                    step: LaneStep::PullFailed(Failure::new("pull_failed", error)),
                };
                runner.observer.observe(&EngineEvent::Lane(pull_failed));
                runner.ports.clock.sleep(PULL_RETRY).await;
                continue;
            }
        };

        if deliveries.is_empty() {
            tokio::select! {
                biased;
                Some(joined) = runs.join_next() => resume_if_panicked(joined),
                () = runner.ports.queue.wait_for_ready(&lane) => {}
            }
            continue;
        }

        for (delivery, slot) in deliveries.into_iter().zip(free) {
            let delivered = delivery.message.build_event(now, TaskStep::Delivered);
            runner.observer.observe(&delivered);
            let run = Arc::clone(&runner).run_delivered_task(delivery, Arc::clone(&config), slot);
            runs.spawn(run);
        }
    }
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
