use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::future::join_all;
use tokio::sync::watch;

use crate::api::Failure;
use crate::api::config::EngineConfig;
use crate::api::lane::Lane;
use crate::api::planner::PlanError;
use crate::api::trigger::{EventBatch, Fired, StreamEvent, Trigger, done_subject};
use crate::engine::schedule::{Schedule, Tick, wait_for_stop};
use crate::engine::{Engine, ErasedPlanner, Registry};
use crate::ports::events::{EventConsumer, EventDelivery, EventStream, StartPolicy};
use crate::ports::observer::{EngineEvent, TriggerEvent, TriggerStep};
use crate::ports::queue::InFlight;
use crate::ports::store::TimerKey;
use crate::protocol::retry::RETRY_BACKOFF;

const PULL_RETRY: Duration = Duration::from_secs(1);
const DONE_BATCH: usize = 100;

pub(crate) struct EventSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    pub(crate) consumer: EventConsumer,
    batch: usize,
    linger: Duration,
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
            let Some((consumer, batch, linger)) =
                build_event_consumer(trigger, format!("{}.{index}", entry.name))
            else {
                continue;
            };
            sources.push(EventSource {
                planner_name: entry.name,
                planner: Arc::clone(&entry.planner),
                consumer,
                batch,
                linger,
            });
        }
    }
    sources
}

pub(super) async fn serve_triggers(engine: &Engine, stop: watch::Receiver<bool>) {
    let events = list_event_sources(&engine.registry);
    let timers = list_timer_sources(&engine.registry, &engine.config);
    let stream = engine.backend.events.as_ref();
    let event_loops = events
        .iter()
        .map(|source| serve_event_source(engine, stream, source, stop.clone()));
    let timer_loops = timers
        .iter()
        .map(|source| serve_timer(engine, source, stop.clone()));
    tokio::join!(join_all(event_loops), join_all(timer_loops));
}

fn build_event_consumer(
    trigger: &Trigger,
    name: String,
) -> Option<(EventConsumer, usize, Duration)> {
    match trigger {
        Trigger::Stream {
            subjects,
            batch,
            linger,
        } => Some((
            EventConsumer {
                name,
                subjects: subjects.iter().map(ToString::to_string).collect(),
                max_in_flight: *batch,
                start_from: StartPolicy::New,
            },
            *batch,
            *linger,
        )),
        Trigger::Done(done) => Some((
            EventConsumer {
                name,
                subjects: vec![done_subject(done.worker())],
                max_in_flight: DONE_BATCH,
                start_from: StartPolicy::Beginning,
            },
            DONE_BATCH,
            Duration::ZERO,
        )),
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
        match collect_batch(engine, stream, source, &mut stop).await {
            Ok(Some(batch)) => plan_and_settle(engine, source, batch).await,
            Ok(None) => break,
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

enum Linger {
    Ready,
    Stopped,
}

async fn collect_batch(
    engine: &Engine,
    stream: &dyn EventStream,
    source: &EventSource,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<Option<Vec<EventDelivery>>> {
    let Some(mut batch) = pull_first_batch(engine, stream, source, stop).await? else {
        return Ok(None);
    };
    if !should_linger(&batch, source) {
        return Ok(Some(batch));
    }
    match linger_for_more(engine, stream, source, &mut batch, stop).await {
        Ok(Linger::Ready) => Ok(Some(batch)),
        Ok(Linger::Stopped) => {
            release_batch(engine, source.planner_name, &batch).await;
            Ok(None)
        }
        Err(error) => {
            release_batch(engine, source.planner_name, &batch).await;
            Err(error)
        }
    }
}

async fn pull_first_batch(
    engine: &Engine,
    stream: &dyn EventStream,
    source: &EventSource,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<Option<Vec<EventDelivery>>> {
    while !*stop.borrow() {
        let pulled = stream.pull(&source.consumer, source.batch).await?;
        if !pulled.is_empty() {
            if *stop.borrow() {
                release_batch(engine, source.planner_name, &pulled).await;
                return Ok(None);
            }
            return Ok(Some(pulled));
        }
        tokio::select! {
            biased;
            () = wait_for_stop(stop) => return Ok(None),
            () = stream.wait_for_ready(&source.consumer) => {}
        }
    }
    Ok(None)
}

fn should_linger(batch: &[EventDelivery], source: &EventSource) -> bool {
    let is_redelivery = batch.iter().any(|delivery| delivery.delivery_count > 1);
    batch.len() < source.batch && !source.linger.is_zero() && !is_redelivery
}

async fn linger_for_more(
    engine: &Engine,
    stream: &dyn EventStream,
    source: &EventSource,
    batch: &mut Vec<EventDelivery>,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<Linger> {
    let deadline = engine.backend.clock.now().await + source.linger;
    while batch.len() < source.batch {
        let now = engine.backend.clock.now().await;
        let Some(remaining) = remaining_until(deadline, now) else {
            break;
        };
        tokio::select! {
            biased;
            () = wait_for_stop(stop) => return Ok(Linger::Stopped),
            () = engine.backend.clock.sleep(remaining) => break,
            () = stream.wait_for_ready(&source.consumer) => {}
        }
        let missing = source.batch - batch.len();
        batch.extend(stream.pull(&source.consumer, missing).await?);
        if *stop.borrow() {
            return Ok(Linger::Stopped);
        }
    }
    Ok(Linger::Ready)
}

fn remaining_until(deadline: SystemTime, now: SystemTime) -> Option<Duration> {
    deadline
        .duration_since(now)
        .ok()
        .filter(|duration| !duration.is_zero())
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

async fn plan_and_settle(engine: &Engine, source: &EventSource, batch: Vec<EventDelivery>) {
    let count = batch.len();
    let delivery_count = batch
        .iter()
        .map(|delivery| delivery.delivery_count)
        .max()
        .unwrap_or(1);
    let (events, in_flight): (Vec<StreamEvent>, Vec<Box<dyn InFlight>>) = batch
        .into_iter()
        .map(|delivery| (delivery.event, delivery.in_flight))
        .unzip();

    let planned = tokio::select! {
        biased;
        never = keep_in_flight(engine, source.planner_name, &in_flight) => match never {},
        planned = plan_by_source_lane(engine, source, events) => planned,
    };

    let attempt = usize::try_from(delivery_count.saturating_sub(1)).unwrap_or(usize::MAX);
    let settled = match (planned, RETRY_BACKOFF.get(attempt)) {
        (Ok(()), _) => ack_all(&in_flight).await,
        (Err(error), Some(retry_after)) => {
            let failure = Failure::new("plan_failed", error);
            let failed = TriggerStep::PlanFailed {
                failure,
                retry_after: *retry_after,
            };
            observe_trigger(engine, source.planner_name, failed).await;
            nack_all(&in_flight, *retry_after).await
        }
        (Err(error), None) => {
            let failure = Failure::new("plan_failed", error);
            let dropped = TriggerStep::Dropped {
                events: count,
                failure,
            };
            observe_trigger(engine, source.planner_name, dropped).await;
            ack_all(&in_flight).await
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

async fn keep_in_flight(
    engine: &Engine,
    planner: &'static str,
    in_flight: &[Box<dyn InFlight>],
) -> Infallible {
    let every = engine.backend.lease_rules.renew_every;
    loop {
        engine.backend.clock.sleep(every).await;
        let results = join_all(in_flight.iter().map(|item| item.ack_progress())).await;
        if let Err(error) = first_error(results) {
            let failed = TriggerStep::SettleFailed(Failure::new("ack_progress_failed", error));
            observe_trigger(engine, planner, failed).await;
        }
    }
}

async fn ack_all(in_flight: &[Box<dyn InFlight>]) -> anyhow::Result<()> {
    first_error(join_all(in_flight.iter().map(|item| item.ack())).await)
}

async fn nack_all(in_flight: &[Box<dyn InFlight>], delay: Duration) -> anyhow::Result<()> {
    first_error(join_all(in_flight.iter().map(|item| item.nack(delay))).await)
}

async fn release_batch(engine: &Engine, planner: &'static str, deliveries: &[EventDelivery]) {
    let results = join_all(
        deliveries
            .iter()
            .map(|delivery| delivery.in_flight.nack(Duration::ZERO)),
    )
    .await;
    if let Err(error) = first_error(results) {
        let failed = TriggerStep::SettleFailed(Failure::new("settle_failed", error));
        observe_trigger(engine, planner, failed).await;
    }
}

fn first_error(results: Vec<anyhow::Result<()>>) -> anyhow::Result<()> {
    results.into_iter().find(Result::is_err).unwrap_or(Ok(()))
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
