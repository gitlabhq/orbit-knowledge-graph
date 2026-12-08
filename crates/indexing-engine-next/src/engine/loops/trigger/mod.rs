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
use crate::ports::observer::{TriggerKind, TriggerStep};
use crate::ports::queue::InFlight;
use crate::ports::store::TimerKey;
use crate::protocol::retry::RETRY_BACKOFF;

const PULL_RETRY: Duration = Duration::from_secs(1);
const DONE_BATCH: usize = 100;

pub(crate) struct EventSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    kind: TriggerKind,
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
        for trigger in &entry.triggers {
            let Some((kind, consumer, batch, linger)) = build_event_consumer(trigger, entry.name)
            else {
                continue;
            };
            sources.push(EventSource {
                planner_name: entry.name,
                planner: Arc::clone(&entry.planner),
                kind,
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
    planner_name: &str,
) -> Option<(TriggerKind, EventConsumer, usize, Duration)> {
    match trigger {
        Trigger::Stream {
            subjects,
            batch,
            linger,
        } => Some((
            TriggerKind::Stream,
            EventConsumer {
                name: format!("{planner_name}.stream.{}", subjects.join("-")),
                subjects: subjects.iter().map(ToString::to_string).collect(),
                max_in_flight: *batch,
                start_from: StartPolicy::New,
            },
            *batch,
            *linger,
        )),
        Trigger::Done(done) => Some((
            TriggerKind::Done,
            EventConsumer {
                name: format!("{planner_name}.done.{}", done.worker()),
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
                let failed = TriggerStep::PullFailed {
                    kind: source.kind,
                    failure: Failure::new("pull_failed", error),
                };
                engine
                    .observe_trigger_step(source.planner_name, failed)
                    .await;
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
            release_batch(engine, source, &batch).await;
            Ok(None)
        }
        Err(error) => {
            release_batch(engine, source, &batch).await;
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
                release_batch(engine, source, &pulled).await;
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
    let now = engine.backend.clock.now().await;
    let deadline = now + source.linger;
    let renew_every = engine.backend.lease_rules.renew_every;
    let mut next_renew = now + renew_every;
    while batch.len() < source.batch {
        let now = engine.backend.clock.now().await;
        let Some(remaining) = remaining_until(deadline, now) else {
            break;
        };
        if remaining_until(next_renew, now).is_none() {
            renew_deliveries(engine, source, batch).await;
            next_renew = now + renew_every;
        }
        let until_renew = remaining_until(next_renew, now).unwrap_or(renew_every);
        let wait = remaining.min(until_renew);
        tokio::select! {
            biased;
            () = wait_for_stop(stop) => return Ok(Linger::Stopped),
            () = engine.backend.clock.sleep(wait) => {
                if wait == remaining {
                    break;
                }
                continue;
            }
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
                let failed = TriggerStep::ClaimFailed {
                    kind: TriggerKind::Timer,
                    failure: Failure::new("timer_claim_failed", error),
                };
                engine
                    .observe_trigger_step(source.planner_name, failed)
                    .await;
            }
        }
    }
}

async fn fire_timer(engine: &Engine, source: &TimerSource) {
    let started = engine.backend.clock.now().await;
    let fired = engine
        .fire_planner(
            source.planner_name,
            source.planner.as_ref(),
            Fired::Timer(source.timer),
            TriggerKind::Timer,
        )
        .await;
    match fired {
        Ok(report) => {
            engine
                .observe_planned(
                    source.planner_name,
                    TriggerKind::Timer,
                    started,
                    report.tasks,
                    0,
                )
                .await;
        }
        Err(error) => {
            let failed = TriggerStep::PlanFailed {
                kind: TriggerKind::Timer,
                failure: Failure::new("plan_failed", error),
                retry_after: Some(source.every),
            };
            engine
                .observe_trigger_step(source.planner_name, failed)
                .await;
        }
    }
}

struct PendingDelivery {
    delivery_count: u64,
    in_flight: Box<dyn InFlight>,
}

async fn plan_and_settle(engine: &Engine, source: &EventSource, batch: Vec<EventDelivery>) {
    let (events, pending): (Vec<StreamEvent>, Vec<PendingDelivery>) = batch
        .into_iter()
        .map(|delivery| {
            let item = PendingDelivery {
                delivery_count: delivery.delivery_count,
                in_flight: delivery.in_flight,
            };
            (delivery.event, item)
        })
        .unzip();

    let started = engine.backend.clock.now().await;
    let event_count = events.len();
    let planned = tokio::select! {
        biased;
        never = keep_in_flight(engine, source, &pending) => match never {},
        planned = plan_by_source_lane(engine, source, events) => planned,
    };

    let settled = match planned {
        Ok(tasks) => {
            engine
                .observe_planned(
                    source.planner_name,
                    source.kind,
                    started,
                    tasks,
                    event_count,
                )
                .await;
            ack_all(&pending).await
        }
        Err(error) => settle_failed_plan(engine, source, &pending, error).await,
    };
    if let Err(error) = settled {
        let failed = TriggerStep::SettleFailed {
            kind: source.kind,
            failure: Failure::new("settle_failed", error),
        };
        engine
            .observe_trigger_step(source.planner_name, failed)
            .await;
    }
}

async fn settle_failed_plan(
    engine: &Engine,
    source: &EventSource,
    pending: &[PendingDelivery],
    error: PlanError,
) -> anyhow::Result<()> {
    let decisions: Vec<Option<Duration>> = pending
        .iter()
        .map(|item| retry_delay(item.delivery_count))
        .collect();
    let shortest_retry = decisions.iter().copied().flatten().min();
    let dropped = decisions.iter().filter(|delay| delay.is_none()).count();
    let failure = Failure::new("plan_failed", error);

    let failed = TriggerStep::PlanFailed {
        kind: source.kind,
        failure: failure.clone(),
        retry_after: shortest_retry,
    };
    engine
        .observe_trigger_step(source.planner_name, failed)
        .await;
    if dropped > 0 {
        let dropped_step = TriggerStep::Dropped {
            kind: source.kind,
            events: dropped,
            failure,
        };
        engine
            .observe_trigger_step(source.planner_name, dropped_step)
            .await;
    }

    let settlements = pending
        .iter()
        .zip(decisions)
        .map(|(item, delay)| async move {
            match delay {
                Some(delay) => item.in_flight.nack(delay).await,
                None => item.in_flight.ack().await,
            }
        });
    first_error(join_all(settlements).await)
}

fn retry_delay(delivery_count: u64) -> Option<Duration> {
    let attempt = usize::try_from(delivery_count.saturating_sub(1)).unwrap_or(usize::MAX);
    RETRY_BACKOFF.get(attempt).copied()
}

async fn plan_by_source_lane(
    engine: &Engine,
    source: &EventSource,
    events: Vec<StreamEvent>,
) -> Result<usize, PlanError> {
    let mut tasks = 0;
    for (lane, events) in group_by_source_lane(events) {
        let fired = Fired::Events(EventBatch::from_lane(events, lane));
        let report = engine
            .fire_planner(
                source.planner_name,
                source.planner.as_ref(),
                fired,
                source.kind,
            )
            .await?;
        tasks += report.tasks;
    }
    Ok(tasks)
}

async fn keep_in_flight(
    engine: &Engine,
    source: &EventSource,
    pending: &[PendingDelivery],
) -> Infallible {
    let every = engine.backend.lease_rules.renew_every;
    loop {
        engine.backend.clock.sleep(every).await;
        let results = join_all(pending.iter().map(|item| item.in_flight.ack_progress())).await;
        if let Err(error) = first_error(results) {
            let failed = TriggerStep::SettleFailed {
                kind: source.kind,
                failure: Failure::new("ack_progress_failed", error),
            };
            engine
                .observe_trigger_step(source.planner_name, failed)
                .await;
        }
    }
}

async fn renew_deliveries(engine: &Engine, source: &EventSource, deliveries: &[EventDelivery]) {
    let results = join_all(
        deliveries
            .iter()
            .map(|delivery| delivery.in_flight.ack_progress()),
    )
    .await;
    if let Err(error) = first_error(results) {
        let failed = TriggerStep::SettleFailed {
            kind: source.kind,
            failure: Failure::new("ack_progress_failed", error),
        };
        engine
            .observe_trigger_step(source.planner_name, failed)
            .await;
    }
}

async fn ack_all(pending: &[PendingDelivery]) -> anyhow::Result<()> {
    first_error(join_all(pending.iter().map(|item| item.in_flight.ack())).await)
}

async fn release_batch(engine: &Engine, source: &EventSource, deliveries: &[EventDelivery]) {
    let results = join_all(
        deliveries
            .iter()
            .map(|delivery| delivery.in_flight.nack(Duration::ZERO)),
    )
    .await;
    if let Err(error) = first_error(results) {
        let failed = TriggerStep::SettleFailed {
            kind: source.kind,
            failure: Failure::new("settle_failed", error),
        };
        engine
            .observe_trigger_step(source.planner_name, failed)
            .await;
    }
}

fn first_error(results: Vec<anyhow::Result<()>>) -> anyhow::Result<()> {
    results.into_iter().find(Result::is_err).unwrap_or(Ok(()))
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
