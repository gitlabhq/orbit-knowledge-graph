use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::anyhow;
use async_trait::async_trait;
use rand::RngExt;

use crate::api::TaskId;
use crate::api::lane::LaneId;
use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::observer::{EngineEvent, Observer};
use crate::ports::queue::{Delivery, InFlight, TaskMessage, TaskProgress, TaskQueue, WorkerKey};
use crate::ports::store::{DeleteOutcome, Revision, Versioned, VersionedStore, WriteOutcome};
use crate::protocol::lease::{Lease, LeaseRules};

use super::SimulatedKeyValue;
use super::world::{Actor, SharedWorld, StepKind, ticks_in};
use crate::testkit::memory::{build_pool_permit_store, build_timer_store};

struct SimulatedPorts {
    world: SharedWorld,
    actor: Actor,
}

struct SimulatedInFlight {
    world: SharedWorld,
    actor: Actor,
    message: usize,
    consumer: usize,
}

const LEASE_RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(20),
};

pub(super) fn build_backend(world: &SharedWorld, actor: Actor) -> Backend {
    let ports = Arc::new(SimulatedPorts {
        world: world.clone(),
        actor,
    });
    Backend {
        clock: ports.clone(),
        queue: ports.clone(),
        leases: ports.clone(),
        pool_permits: build_pool_permit_store(),
        pending: ports.clone(),
        progress: ports,
        timers: build_timer_store(),
        events: world.events.clone(),
        lease_rules: LEASE_RULES,
    }
}

pub(super) fn build_world_observer(world: &SharedWorld, actor: Actor) -> Arc<dyn Observer> {
    Arc::new(SimulatedPorts {
        world: world.clone(),
        actor,
    })
}

#[async_trait]
impl Clock for SimulatedPorts {
    async fn now(&self) -> SystemTime {
        self.world.begin_step(self.actor, StepKind::Any).await
    }

    async fn sleep(&self, duration: Duration) {
        self.world.stop_unless_allowed(self.actor).await;
        tokio::time::sleep(duration).await;
    }
}

#[async_trait]
impl TaskQueue for SimulatedPorts {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        self.world.stop_unless_allowed(self.actor).await;
        {
            let mut world = self.world.lock();
            if world.consume_planner_crash() {
                world.record_planner_crash();
                return Err(anyhow!("the planner crashed before it published the task"));
            }
            world.publish(&message);
        }
        self.world.notify_changed();
        Ok(())
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        self.world.stop_unless_allowed(self.actor).await;
        let Actor::Process {
            index: consumer, ..
        } = self.actor
        else {
            return Ok(Vec::new());
        };
        let mut world = self.world.lock();
        let mut ready = world.find_ready_messages_on(lane);
        let mut deliveries = Vec::new();
        while deliveries.len() < max && !ready.is_empty() {
            let pick = world.rng.random_range(0..ready.len());
            let message = ready.remove(pick);
            let Some(payload) = world.deliver(consumer, message) else {
                return Err(anyhow!("the broker holds a task that nobody published"));
            };
            deliveries.push(Delivery {
                message: payload,
                delivery_count: world.broker.messages()[message].deliveries,
                in_flight: Box::new(SimulatedInFlight {
                    world: self.world.clone(),
                    actor: self.actor,
                    message,
                    consumer,
                }),
            });
        }
        Ok(deliveries)
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        self.world.stop_unless_allowed(self.actor).await;
        self.world.wait_for_ready_message_on(lane).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        std::future::pending().await
    }
}

#[async_trait]
impl InFlight for SimulatedInFlight {
    async fn ack(&self) -> anyhow::Result<()> {
        self.world.stop_unless_allowed(self.actor).await;
        self.world.lock().broker.ack(self.message);
        Ok(())
    }

    async fn ack_progress(&self) -> anyhow::Result<()> {
        self.world.stop_unless_allowed(self.actor).await;
        let mut world = self.world.lock();
        let now = world.now_tick();
        world.broker.ack_progress(self.message, self.consumer, now);
        Ok(())
    }

    async fn nack(&self, delay: Duration) -> anyhow::Result<()> {
        self.world.stop_unless_allowed(self.actor).await;
        let mut world = self.world.lock();
        let redeliver_at = world.now_tick() + ticks_in(delay);
        world.broker.nack(self.message, redeliver_at);
        Ok(())
    }
}

#[async_trait]
impl VersionedStore<WorkerKey, Lease> for SimulatedPorts {
    async fn read(&self, _key: &WorkerKey) -> anyhow::Result<Versioned<Lease>> {
        self.world.interleave_inside_step(self.actor).await;
        let world = self.world.lock();
        Ok(world.lease.entry())
    }

    async fn write(
        &self,
        _key: &WorkerKey,
        expected: Revision,
        lease: &Lease,
    ) -> anyhow::Result<WriteOutcome> {
        self.world.interleave_inside_step(self.actor).await;
        let mut world = self.world.lock();
        if let Actor::Process { index, .. } = self.actor
            && let Lease::Held(_) = lease
            && world.consume_renewal_failure(index)
        {
            return Err(anyhow!("the renewal did not reach the key-value store"));
        }
        let Some(written) = put_versioned(&mut world.lease, expected, Some(lease.clone())) else {
            world.count("LeaseConflict");
            return Ok(WriteOutcome::Conflict);
        };
        Ok(WriteOutcome::Written(written))
    }

    async fn delete(&self, _key: &WorkerKey, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        self.world.interleave_inside_step(self.actor).await;
        let mut world = self.world.lock();
        if put_versioned(&mut world.lease, expected, None).is_none() {
            world.count("LeaseConflict");
            return Ok(DeleteOutcome::Conflict);
        }
        Ok(DeleteOutcome::Deleted)
    }
}

#[async_trait]
impl VersionedStore<WorkerKey, TaskMessage> for SimulatedPorts {
    async fn read(&self, _key: &WorkerKey) -> anyhow::Result<Versioned<TaskMessage>> {
        self.world.interleave_inside_step(self.actor).await;
        let world = self.world.lock();
        Ok(world.pending.entry())
    }

    async fn write(
        &self,
        _key: &WorkerKey,
        expected: Revision,
        task: &TaskMessage,
    ) -> anyhow::Result<WriteOutcome> {
        self.world.interleave_inside_step(self.actor).await;
        let mut world = self.world.lock();
        let Some(written) = put_versioned(&mut world.pending, expected, Some(task.clone())) else {
            world.count("PendingConflict");
            return Ok(WriteOutcome::Conflict);
        };
        Ok(WriteOutcome::Written(written))
    }

    async fn delete(&self, _key: &WorkerKey, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        self.world.interleave_inside_step(self.actor).await;
        let mut world = self.world.lock();
        if put_versioned(&mut world.pending, expected, None).is_none() {
            world.count("PendingConflict");
            return Ok(DeleteOutcome::Conflict);
        }
        Ok(DeleteOutcome::Deleted)
    }
}

impl Observer for SimulatedPorts {
    fn observe(&self, event: &EngineEvent) {
        match event {
            EngineEvent::Task(event) => {
                let mut world = self.world.lock();
                if world.allow_port_call(self.actor) {
                    world.apply_task_event(self.actor, event);
                }
            }
            EngineEvent::Lane(_)
            | EngineEvent::Slot(_)
            | EngineEvent::Pool(_)
            | EngineEvent::Trigger(_)
            | EngineEvent::Reconcile(_) => {}
        }
    }
}

#[async_trait]
impl VersionedStore<TaskId, TaskProgress> for SimulatedPorts {
    async fn read(&self, task: &TaskId) -> anyhow::Result<Versioned<TaskProgress>> {
        self.world.interleave_inside_step(self.actor).await;
        let world = self.world.lock();
        let entry = world.progress.get(task).map(SimulatedKeyValue::entry);
        Ok(entry.unwrap_or_else(Versioned::absent))
    }

    async fn write(
        &self,
        task: &TaskId,
        expected: Revision,
        progress: &TaskProgress,
    ) -> anyhow::Result<WriteOutcome> {
        self.world.interleave_inside_step(self.actor).await;
        let mut world = self.world.lock();
        let store = world.progress.entry(*task).or_default();
        Ok(match put_versioned(store, expected, Some(*progress)) {
            Some(written) => WriteOutcome::Written(written),
            None => WriteOutcome::Conflict,
        })
    }

    async fn delete(&self, task: &TaskId, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        self.world.interleave_inside_step(self.actor).await;
        let mut world = self.world.lock();
        let store = world.progress.entry(*task).or_default();
        Ok(match put_versioned(store, expected, None) {
            Some(_) => DeleteOutcome::Deleted,
            None => DeleteOutcome::Conflict,
        })
    }
}

fn put_versioned<V>(
    store: &mut SimulatedKeyValue<V>,
    expected: Revision,
    value: Option<V>,
) -> Option<Revision> {
    store.put(expected, value).ok()
}
