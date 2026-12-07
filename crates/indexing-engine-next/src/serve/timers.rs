use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use super::schedule::{Schedule, Tick};
use crate::builder::{Engine, ErasedPlanner, Registry};
use crate::config::EngineConfig;
use crate::event::{Failure, TriggerStep};
use crate::trigger::{Fired, TimerKey, Trigger};

pub(crate) struct TimerSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    timer: &'static str,
    key: TimerKey,
    every: Duration,
}

pub(crate) fn list_timer_sources(registry: &Registry, config: &EngineConfig) -> Vec<TimerSource> {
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

impl Engine {
    pub(super) async fn serve_timer(&self, source: &TimerSource, mut stop: watch::Receiver<bool>) {
        let mut schedule = Schedule::from_next_boundary(source.key.clone(), source.every);
        while let Some(tick) = schedule.wait_for_tick(&self.backend, &mut stop).await {
            match tick {
                Tick::Claimed => self.fire_timer(source).await,
                Tick::ClaimFailed(error) => {
                    let failure = Failure::new("timer_claim_failed", error);
                    let failed = TriggerStep::ClaimFailed(failure);
                    self.observe_trigger(source.planner_name, failed).await;
                }
            }
        }
    }

    async fn fire_timer(&self, source: &TimerSource) {
        let fired = self
            .fire_planner(source.planner.as_ref(), Fired::Timer(source.timer))
            .await;
        if let Err(error) = fired {
            let failed = TriggerStep::PlanFailed {
                failure: Failure::new("plan_failed", error),
                retry_after: source.every,
            };
            self.observe_trigger(source.planner_name, failed).await;
        }
    }
}
