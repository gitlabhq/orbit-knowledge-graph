use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::api::Failure;
use crate::api::config::EngineConfig;
use crate::api::lane::Lane;
use crate::api::planner::PlanError;
use crate::api::trigger::{EventBatch, Fired, StreamEvent, Trigger, done_subject};
use crate::engine::schedule::{Schedule, Tick, wait_for_stop};
use crate::engine::{Engine, ErasedPlanner, Registry};
use crate::ports::events::{EventConsumer, EventDelivery, EventStream};
use crate::ports::observer::{EngineEvent, TriggerEvent, TriggerStep};
use crate::ports::store::TimerKey;
use crate::protocol::retry::RETRY_BACKOFF;

const PULL_RETRY: Duration = Duration::from_secs(1);
const DONE_BATCH: usize = 100;

pub(crate) struct EventSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    pub(crate) consumer: EventConsumer,
}

struct TimerSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    timer: &'static str,
    key: TimerKey,
    every: Duration,
}

pub(crate) fn list_event_sources(registry: &Registry) -> Vec<EventSource> {
    let mut sources = Vec::new();
    for entry in registry.list_planners() {
        for (index, trigger) in entry.triggers.iter().enumerate() {
            let Some(consumer) = build_event_consumer(trigger, format!("{}.{index}", entry.name))
            else {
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

pub(super) async fn serve_triggers(engine: &Engine, stop: watch::Receiver<bool>) {
    let events = list_event_sources(&engine.registry);
    let timers = list_timer_sources(&engine.registry, &engine.config);
    let event_loops = match &engine.backend.events {
        Some(stream) => events
            .iter()
            .map(|source| serve_event_source(engine, stream.as_ref(), source, stop.clone()))
            .collect(),
        None => Vec::new(),
    };
    let timer_loops = timers
        .iter()
        .map(|source| serve_timer(engine, source, stop.clone()));
    tokio::join!(
        futures::future::join_all(event_loops),
        futures::future::join_all(timer_loops)
    );
}

fn build_event_consumer(trigger: &Trigger, name: String) -> Option<EventConsumer> {
    match trigger {
        Trigger::Stream {
            subjects,
            batch,
            linger,
        } => Some(EventConsumer {
            name,
            subjects: subjects.iter().map(ToString::to_string).collect(),
            batch: *batch,
            linger: *linger,
        }),
        Trigger::Done(done) => Some(EventConsumer {
            name,
            subjects: vec![done_subject(done.worker())],
            batch: DONE_BATCH,
            linger: Duration::ZERO,
        }),
        Trigger::Timer(_) => None,
    }
}

fn list_timer_sources(registry: &Registry, config: &EngineConfig) -> Vec<TimerSource> {
    let mut sources = Vec::new();
    for entry in registry.list_planners() {
        for trigger in &entry.triggers {
            let Trigger::Timer(timer) = trigger else {
                continue;
            };
            let Some(timer_config) = config.timers.get(*timer) else {
                continue;
            };
            sources.push(TimerSource {
                planner_name: entry.name,
                planner: Arc::clone(&entry.planner),
                timer,
                key: TimerKey::Planner {
                    planner: entry.name.to_owned(),
                    timer: (*timer).to_owned(),
                },
                every: timer_config.every.get(),
            });
        }
    }
    sources
}

async fn serve_event_source(
    engine: &Engine,
    stream: &dyn EventStream,
    source: &EventSource,
    mut stop: watch::Receiver<bool>,
) {
    while !*stop.borrow() {
        let pulled = tokio::select! {
            biased;
            () = wait_for_stop(&mut stop) => break,
            pulled = stream.pull(&source.consumer) => pulled,
        };
        match pulled {
            Ok(delivery) => plan_and_settle(engine, source, delivery).await,
            Err(error) => {
                let failed = TriggerStep::PullFailed(Failure::new("pull_failed", error));
                observe_trigger(engine, source.planner_name, failed).await;
                tokio::select! {
                    biased;
                    () = wait_for_stop(&mut stop) => break,
                    () = engine.backend.clock.sleep(PULL_RETRY) => {}
                }
            }
        }
    }
}

async fn serve_timer(engine: &Engine, source: &TimerSource, mut stop: watch::Receiver<bool>) {
    let mut schedule = Schedule::from_next_boundary(source.key.clone(), source.every);
    while let Some(tick) = schedule.wait_for_tick(&engine.backend, &mut stop).await {
        match tick {
            Tick::Claimed => fire_timer(engine, source).await,
            Tick::ClaimFailed(error) => {
                let failure = Failure::new("timer_claim_failed", error);
                let failed = TriggerStep::ClaimFailed(failure);
                observe_trigger(engine, source.planner_name, failed).await;
            }
        }
    }
}

async fn fire_timer(engine: &Engine, source: &TimerSource) {
    let fired = engine
        .fire_planner(source.planner.as_ref(), Fired::Timer(source.timer))
        .await;
    if let Err(error) = fired {
        let failed = TriggerStep::PlanFailed {
            failure: Failure::new("plan_failed", error),
            retry_after: source.every,
        };
        observe_trigger(engine, source.planner_name, failed).await;
    }
}

async fn plan_and_settle(engine: &Engine, source: &EventSource, delivery: EventDelivery) {
    let count = delivery.events.len();
    let planned = plan_by_source_lane(engine, source, delivery.events).await;

    let attempt = usize::try_from(delivery.delivery_count.saturating_sub(1)).unwrap_or(usize::MAX);
    let settled = match (planned, RETRY_BACKOFF.get(attempt)) {
        (Ok(()), _) => delivery.in_flight.ack().await,
        (Err(error), Some(retry_after)) => {
            let failure = Failure::new("plan_failed", error);
            let failed = TriggerStep::PlanFailed {
                failure,
                retry_after: *retry_after,
            };
            observe_trigger(engine, source.planner_name, failed).await;
            delivery.in_flight.nack(*retry_after).await
        }
        (Err(error), None) => {
            let failure = Failure::new("plan_failed", error);
            let dropped = TriggerStep::Dropped {
                events: count,
                failure,
            };
            observe_trigger(engine, source.planner_name, dropped).await;
            delivery.in_flight.ack().await
        }
    };

    if let Err(error) = settled {
        let failed = TriggerStep::SettleFailed(Failure::new("settle_failed", error));
        observe_trigger(engine, source.planner_name, failed).await;
    }
}

async fn plan_by_source_lane(
    engine: &Engine,
    source: &EventSource,
    events: Vec<StreamEvent>,
) -> Result<(), PlanError> {
    for (lane, events) in group_by_source_lane(events) {
        let fired = Fired::Events(EventBatch::from_lane(events, lane));
        engine.fire_planner(source.planner.as_ref(), fired).await?;
    }
    Ok(())
}

async fn observe_trigger(engine: &Engine, planner: &'static str, step: TriggerStep) {
    let event = TriggerEvent {
        at: engine.backend.clock.now().await,
        planner,
        step,
    };
    engine.observer.observe(&EngineEvent::Trigger(event));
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
