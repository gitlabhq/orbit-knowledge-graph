use std::sync::Arc;
use std::time::Duration;

use crate::builder::{Engine, ErasedPlanner, Registry};
use crate::event::{EngineEvent, Failure, TriggerEvent, TriggerStep};
use crate::lane::Lane;
use crate::next_step::RETRY_BACKOFF;
use crate::planner::PlanError;
use crate::ports::Ports;
use crate::trigger::{
    EventBatch, EventConsumer, Fired, PulledEvents, StreamEvent, Trigger, format_done_subject,
};

const DONE_BATCH: usize = 100;
const PULL_RETRY: Duration = Duration::from_secs(1);

pub(crate) struct EventSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    consumer: EventConsumer,
    batch: usize,
    linger: Duration,
}

pub(crate) fn list_event_sources(registry: &Registry) -> Vec<EventSource> {
    let mut sources = Vec::new();
    for entry in registry.list_planners() {
        for (index, trigger) in entry.triggers.iter().enumerate() {
            let (subjects, batch, linger) = match trigger {
                Trigger::Stream {
                    subjects,
                    batch,
                    linger,
                } => (
                    subjects.iter().map(ToString::to_string).collect(),
                    *batch,
                    *linger,
                ),
                Trigger::Done(done) => (
                    vec![format_done_subject(done.worker())],
                    DONE_BATCH,
                    Duration::ZERO,
                ),
                Trigger::Cron(_) => continue,
            };
            sources.push(EventSource {
                planner_name: entry.name,
                planner: Arc::clone(&entry.planner),
                consumer: EventConsumer {
                    name: format!("{}.{index}", entry.name),
                    subjects,
                },
                batch,
                linger,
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
            let pulled = ports
                .events
                .pull(&source.consumer, source.batch, source.linger)
                .await;
            let pulled = match pulled {
                Ok(pulled) => pulled,
                Err(error) => {
                    let failed = TriggerStep::PullFailed(Failure::new("pull_failed", error));
                    self.observe_trigger(ports, source, failed).await;
                    ports.clock.sleep(PULL_RETRY).await;
                    continue;
                }
            };
            self.plan_and_settle(ports, source, pulled).await;
        }
    }

    async fn plan_and_settle(&self, ports: &Ports, source: &EventSource, pulled: PulledEvents) {
        let count = pulled.events.len();
        let planned = self.plan_by_source_lane(ports, source, pulled.events).await;

        let attempt = usize::try_from(pulled.deliveries.saturating_sub(1)).unwrap_or(usize::MAX);
        let settled = match (planned, RETRY_BACKOFF.get(attempt)) {
            (Ok(()), _) => pulled.settle.ack().await,
            (Err(error), Some(retry_after)) => {
                let failure = Failure::new("plan_failed", error);
                let failed = TriggerStep::PlanFailed {
                    failure,
                    retry_after: *retry_after,
                };
                self.observe_trigger(ports, source, failed).await;
                pulled.settle.nack(*retry_after).await
            }
            (Err(error), None) => {
                let failure = Failure::new("plan_failed", error);
                let dropped = TriggerStep::Dropped {
                    events: count,
                    failure,
                };
                self.observe_trigger(ports, source, dropped).await;
                pulled.settle.ack().await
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
            let fired = Fired::Events(EventBatch::from_stream(events, lane));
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
