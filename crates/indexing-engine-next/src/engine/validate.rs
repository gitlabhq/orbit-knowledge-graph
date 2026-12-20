use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::Module;
use super::registry::{PlannerEntry, ReconcilerEntry, Registry};
use crate::api::config::{EngineConfig, MAX_LANE_AGE, MAX_TASK_AGE, format_duration};
use crate::api::lane::{LaneId, is_valid_name};
use crate::api::reconciler::TICK_LIMIT;
use crate::api::trigger::Trigger;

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
        "the config lane {lane} keeps tasks for {}, which exceeds the max lane age of {} (half the max task age of {})",
        format_duration(*max_age),
        format_duration(MAX_LANE_AGE),
        format_duration(MAX_TASK_AGE)
    )]
    LaneOlderThanMaxLaneAge { lane: LaneId, max_age: Duration },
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
        "the planner {planner} has the timer {timer}, but the planner config sets no interval for it"
    )]
    UnconfiguredTimer {
        planner: &'static str,
        timer: &'static str,
    },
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

pub(super) fn build_registry(
    module: Module,
    config: &EngineConfig,
) -> Result<Registry, BuildError> {
    let workers = index_unique("worker", module.workers, |entry| (entry.name, entry.worker))?;
    let planners = index_unique("planner", module.planners, |entry| (entry.name, entry))?;
    let reconcilers = index_unique("reconciler", module.reconcilers, |entry| {
        (entry.name, entry)
    })?;
    let pools = index_unique_names("pool", module.pools)?;

    for (lane, lane_config) in &config.lanes {
        if !workers.contains_key(lane.worker()) {
            return Err(BuildError::UnknownLaneWorker { lane: lane.clone() });
        }
        if lane_config.max_age > MAX_LANE_AGE {
            return Err(BuildError::LaneOlderThanMaxLaneAge {
                lane: lane.clone(),
                max_age: lane_config.max_age,
            });
        }
    }
    for pool in config.pools.keys() {
        if !pools.contains(pool.as_str()) {
            return Err(BuildError::UnregisteredPool { pool: pool.clone() });
        }
    }

    let done_listeners = collect_done_listeners(planners.values(), &workers, config)?;
    check_reconcilers(reconcilers.values())?;

    Ok(Registry::new(
        workers,
        planners,
        reconcilers,
        pools,
        done_listeners,
    ))
}

fn index_unique<T, V>(
    kind: &'static str,
    items: Vec<T>,
    split: impl Fn(T) -> (&'static str, V),
) -> Result<BTreeMap<&'static str, V>, BuildError> {
    let mut map = BTreeMap::new();
    for item in items {
        let (name, value) = split(item);
        if !is_valid_name(name) {
            return Err(BuildError::InvalidName {
                kind,
                name: name.to_owned(),
            });
        }
        if map.insert(name, value).is_some() {
            return Err(BuildError::DuplicateName {
                kind,
                name: name.to_owned(),
            });
        }
    }
    Ok(map)
}

fn index_unique_names(
    kind: &'static str,
    names: Vec<&'static str>,
) -> Result<BTreeSet<&'static str>, BuildError> {
    let mut set = BTreeSet::new();
    for name in names {
        if !is_valid_name(name) {
            return Err(BuildError::InvalidName {
                kind,
                name: name.to_owned(),
            });
        }
        if !set.insert(name) {
            return Err(BuildError::DuplicateName {
                kind,
                name: name.to_owned(),
            });
        }
    }
    Ok(set)
}

fn collect_done_listeners<'a, W>(
    planners: impl Iterator<Item = &'a PlannerEntry>,
    workers: &BTreeMap<&'static str, W>,
    config: &EngineConfig,
) -> Result<BTreeSet<&'static str>, BuildError> {
    let mut listeners = BTreeSet::new();
    for planner in planners {
        for trigger in &planner.triggers {
            match trigger {
                Trigger::Done(done) if !workers.contains_key(done.worker()) => {
                    return Err(BuildError::UnregisteredDoneSource {
                        planner: planner.name,
                        worker: done.worker(),
                    });
                }
                Trigger::Done(done) => {
                    listeners.insert(done.worker());
                }
                Trigger::Stream { batch: 0, .. } => {
                    return Err(BuildError::EmptyTriggerBatch {
                        planner: planner.name,
                    });
                }
                Trigger::Timer(timer) if config.planner && !config.timers.contains_key(*timer) => {
                    return Err(BuildError::UnconfiguredTimer {
                        planner: planner.name,
                        timer,
                    });
                }
                Trigger::Stream { .. } | Trigger::Timer(_) => {}
            }
        }
    }
    Ok(listeners)
}

fn check_reconcilers<'a>(
    reconcilers: impl Iterator<Item = &'a ReconcilerEntry>,
) -> Result<(), BuildError> {
    let mut writers: BTreeMap<&'static str, &'static str> = BTreeMap::new();
    for reconciler in reconcilers {
        for table in reconciler.writes {
            if let Some(first) = writers.insert(table, reconciler.name) {
                return Err(BuildError::SharedWrite {
                    table,
                    first,
                    second: reconciler.name,
                });
            }
        }
        if reconciler.every < TICK_LIMIT {
            return Err(BuildError::ReconcilerTooFrequent {
                reconciler: reconciler.name,
                every: reconciler.every,
            });
        }
    }
    Ok(())
}
