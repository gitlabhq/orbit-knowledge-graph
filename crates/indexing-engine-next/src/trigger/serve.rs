use std::sync::Arc;
use std::time::Duration;

use crate::builder::{Engine, ErasedPlanner, Registry};
use crate::event::{EngineEvent, Failure, TriggerEvent, TriggerStep};
use crate::lane::Lane;
use crate::next_step::RETRY_BACKOFF;
use crate::planner::PlanError;
use crate::ports::Ports;
use crate::stream::{EventConsumer, EventDelivery, StreamEvent};

use super::{EventBatch, Fired};

const PULL_RETRY: Duration = Duration::from_secs(1);

pub(crate) struct EventSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    pub(crate) consumer: EventConsumer,
}

pub(crate) fn list_event_sources(registry: &Registry) -> Vec<EventSource> {
    let mut sources = Vec::new();
    for entry in registry.list_planners() {
        for (index, trigger) in entry.triggers.iter().enumerate() {
            let Some(consumer) = trigger.event_consumer(format!("{}.{index}", entry.name)) else {
                continue;
            };
            sources.push(EventSource {
                planner_name: entry.name,
                planner: Arc::clone(&entry.planner),
                consumer,
            });
        }
    }
    sources
}

impl Engine {
    pub(crate) async fn serve_triggers(&self, ports: &Ports) {
        let sources = list_event_sources(&self.registry);
        let loops = sources
            .iter()
            .map(|source| self.serve_event_source(ports, source));
        futures::future::join_all(loops).await;
    }

    async fn serve_event_source(&self, ports: &Ports, source: &EventSource) {
        loop {
            match ports.events.pull(&source.consumer).await {
                Ok(delivery) => self.plan_and_settle(ports, source, delivery).await,
                Err(error) => {
                    let failed = TriggerStep::PullFailed(Failure::new("pull_failed", error));
                    self.observe_trigger(ports, source, failed).await;
                    ports.clock.sleep(PULL_RETRY).await;
                }
            }
        }
    }

    async fn plan_and_settle(&self, ports: &Ports, source: &EventSource, delivery: EventDelivery) {
        let count = delivery.events.len();
        let planned = self
            .plan_by_source_lane(ports, source, delivery.events)
            .await;

        let attempt =
            usize::try_from(delivery.delivery_count.saturating_sub(1)).unwrap_or(usize::MAX);
        let settled = match (planned, RETRY_BACKOFF.get(attempt)) {
            (Ok(()), _) => delivery.in_flight.ack().await,
            (Err(error), Some(retry_after)) => {
                let failure = Failure::new("plan_failed", error);
                let failed = TriggerStep::PlanFailed {
                    failure,
                    retry_after: *retry_after,
                };
                self.observe_trigger(ports, source, failed).await;
                delivery.in_flight.nack(*retry_after).await
            }
            (Err(error), None) => {
                let failure = Failure::new("plan_failed", error);
                let dropped = TriggerStep::Dropped {
                    events: count,
                    failure,
                };
                self.observe_trigger(ports, source, dropped).await;
                delivery.in_flight.ack().await
            }
        };

        if let Err(error) = settled {
            let failed = TriggerStep::SettleFailed(Failure::new("settle_failed", error));
            self.observe_trigger(ports, source, failed).await;
        }
    }

    async fn plan_by_source_lane(
        &self,
        ports: &Ports,
        source: &EventSource,
        events: Vec<StreamEvent>,
    ) -> Result<(), PlanError> {
        for (lane, events) in group_by_source_lane(events) {
            let fired = Fired::Events(EventBatch::from_lane(events, lane));
            self.fire_planner(ports, source.planner.as_ref(), fired)
                .await?;
        }
        Ok(())
    }

    async fn observe_trigger(&self, ports: &Ports, source: &EventSource, step: TriggerStep) {
        let event = TriggerEvent {
            at: ports.clock.now().await,
            planner: source.planner_name,
            step,
        };
        self.observer.observe(&EngineEvent::Trigger(event));
    }
}

fn group_by_source_lane(events: Vec<StreamEvent>) -> Vec<(Option<Lane>, Vec<StreamEvent>)> {
    let mut groups: Vec<(Option<Lane>, Vec<StreamEvent>)> = Vec::new();
    for event in events {
        match groups.iter_mut().find(|(lane, _)| *lane == event.lane) {
            Some((_, group)) => group.push(event),
            None => groups.push((event.lane.clone(), vec![event])),
        }
    }
    groups
}
