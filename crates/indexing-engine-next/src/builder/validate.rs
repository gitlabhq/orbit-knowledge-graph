use std::collections::{BTreeMap, BTreeSet};

use std::time::Duration;

use crate::backend::Backend;
use crate::builder::EngineBuilder;
use crate::config::{MAX_TASK_AGE, format_duration};
use crate::lane::{LaneId, is_valid_name};
use crate::reconciler::TICK_LIMIT;
use crate::trigger::Trigger;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum BuildError {
    #[error(
        "the {kind} name {name:?} must be parts of lowercase letters, digits or _ joined by dots"
    )]
    InvalidName { kind: &'static str, name: String },
    #[error("two of the registered {kind}s have the name {name}")]
    DuplicateName { kind: &'static str, name: String },
    #[error("the config lane {lane} belongs to no registered worker")]
    UnknownLaneWorker { lane: LaneId },
    #[error(
        "the config lane {lane} moves timed out tasks to {on_timeout}, which is not a lane of the same worker"
    )]
    UnknownTimeoutLane { lane: LaneId, on_timeout: LaneId },
    #[error(
        "the config lane {lane} keeps tasks for {}, which is not below the max task age of {}",
        format_duration(*max_age),
        format_duration(MAX_TASK_AGE)
    )]
    LaneOlderThanMaxTaskAge { lane: LaneId, max_age: Duration },
    #[error("the config sizes the pool {pool}, but no module registered it")]
    UnregisteredPool { pool: String },
    #[error("the planner {planner} waits for the worker {worker}, but no module registered it")]
    UnregisteredDoneSource {
        planner: &'static str,
        worker: &'static str,
    },
    #[error("the planner {planner} has a stream trigger that takes no events at a time")]
    EmptyTriggerBatch { planner: &'static str },
    #[error(
        "the planner {planner} has the timer {timer}, but the planner pod config sets no interval for it"
    )]
    UnconfiguredTimer {
        planner: &'static str,
        timer: &'static str,
    },
    #[error("the planner {planner} fires on events, but the backend has no event stream")]
    NoEventStream { planner: &'static str },
    #[error(
        "the reconciler {reconciler} runs every {}, but one tick may last {}",
        format_duration(*every),
        format_duration(TICK_LIMIT)
    )]
    ReconcilerTooFrequent {
        reconciler: &'static str,
        every: Duration,
    },
    #[error("the reconcilers {first} and {second} both write {table}")]
    SharedWrite {
        table: &'static str,
        first: &'static str,
        second: &'static str,
    },
}

pub(super) fn reject_invalid_or_duplicate_names(builder: &EngineBuilder) -> Result<(), BuildError> {
    reject_invalid_or_duplicate(
        "worker",
        builder.module.workers.iter().map(|entry| entry.name),
    )?;
    reject_invalid_or_duplicate(
        "planner",
        builder.module.planners.iter().map(|entry| entry.name),
    )?;
    reject_invalid_or_duplicate(
        "reconciler",
        builder.module.reconcilers.iter().map(|entry| entry.name),
    )?;
    reject_invalid_or_duplicate("pool", builder.module.pools.iter().copied())
}

pub(super) fn reject_unknown_lanes(builder: &EngineBuilder) -> Result<(), BuildError> {
    let workers: BTreeSet<&str> = builder
        .module
        .workers
        .iter()
        .map(|entry| entry.name)
        .collect();
    for (lane, config) in &builder.config.lanes {
        if !workers.contains(lane.worker()) {
            return Err(BuildError::UnknownLaneWorker { lane: lane.clone() });
        }
        if let Some(on_timeout) = &config.on_timeout
            && on_timeout.worker() != lane.worker()
        {
            return Err(BuildError::UnknownTimeoutLane {
                lane: lane.clone(),
                on_timeout: on_timeout.clone(),
            });
        }
    }
    Ok(())
}

pub(super) fn reject_lanes_older_than_max_task_age(
    builder: &EngineBuilder,
) -> Result<(), BuildError> {
    for (lane, config) in &builder.config.lanes {
        if config.max_age >= MAX_TASK_AGE {
            return Err(BuildError::LaneOlderThanMaxTaskAge {
                lane: lane.clone(),
                max_age: config.max_age,
            });
        }
    }
    Ok(())
}

pub(super) fn reject_unregistered_pools(builder: &EngineBuilder) -> Result<(), BuildError> {
    for pool in builder.config.pools.keys() {
        if !builder.module.pools.contains(&pool.as_str()) {
            return Err(BuildError::UnregisteredPool { pool: pool.clone() });
        }
    }
    Ok(())
}

pub(super) fn reject_done_triggers_on_unknown_workers(
    builder: &EngineBuilder,
) -> Result<(), BuildError> {
    let workers: BTreeSet<&str> = builder
        .module
        .workers
        .iter()
        .map(|entry| entry.name)
        .collect();
    for planner in &builder.module.planners {
        for trigger in &planner.triggers {
            if let Trigger::Done(done) = trigger
                && !workers.contains(done.worker())
            {
                return Err(BuildError::UnregisteredDoneSource {
                    planner: planner.name,
                    worker: done.worker(),
                });
            }
        }
    }
    Ok(())
}

pub(super) fn reject_empty_trigger_batches(builder: &EngineBuilder) -> Result<(), BuildError> {
    for planner in &builder.module.planners {
        for trigger in &planner.triggers {
            if let Trigger::Stream { batch: 0, .. } = trigger {
                return Err(BuildError::EmptyTriggerBatch {
                    planner: planner.name,
                });
            }
        }
    }
    Ok(())
}

pub(super) fn reject_unconfigured_timers(builder: &EngineBuilder) -> Result<(), BuildError> {
    if !builder.config.planner {
        return Ok(());
    }
    for planner in &builder.module.planners {
        for trigger in &planner.triggers {
            if let Trigger::Timer(timer) = trigger
                && !builder.config.timers.contains_key(*timer)
            {
                return Err(BuildError::UnconfiguredTimer {
                    planner: planner.name,
                    timer,
                });
            }
        }
    }
    Ok(())
}

pub(super) fn reject_tables_with_two_writers(builder: &EngineBuilder) -> Result<(), BuildError> {
    let mut writers: BTreeMap<&'static str, &'static str> = BTreeMap::new();
    for reconciler in &builder.module.reconcilers {
        for table in reconciler.writes {
            if let Some(first) = writers.insert(table, reconciler.name) {
                return Err(BuildError::SharedWrite {
                    table,
                    first,
                    second: reconciler.name,
                });
            }
        }
    }
    Ok(())
}

fn reject_invalid_or_duplicate(
    kind: &'static str,
    names: impl Iterator<Item = &'static str>,
) -> Result<(), BuildError> {
    let mut seen = BTreeSet::new();
    for name in names {
        if !is_valid_name(name) {
            return Err(BuildError::InvalidName {
                kind,
                name: name.to_owned(),
            });
        }
        if !seen.insert(name) {
            return Err(BuildError::DuplicateName {
                kind,
                name: name.to_owned(),
            });
        }
    }
    Ok(())
}

pub(super) fn reject_event_triggers_without_event_stream(
    builder: &EngineBuilder,
    backend: &Backend,
) -> Result<(), BuildError> {
    if backend.events.is_some() {
        return Ok(());
    }
    for entry in &builder.module.planners {
        for trigger in &entry.triggers {
            match trigger {
                Trigger::Timer(_) => {}
                Trigger::Stream { .. } | Trigger::Done(_) => {
                    return Err(BuildError::NoEventStream {
                        planner: entry.name,
                    });
                }
            }
        }
    }
    Ok(())
}

pub(super) fn reject_reconcilers_more_frequent_than_a_tick(
    builder: &EngineBuilder,
) -> Result<(), BuildError> {
    for reconciler in &builder.module.reconcilers {
        if reconciler.every < TICK_LIMIT {
            return Err(BuildError::ReconcilerTooFrequent {
                reconciler: reconciler.name,
                every: reconciler.every,
            });
        }
    }
    Ok(())
}
