use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::builder::{Engine, ErasedPlanner, Registry};
use crate::config::EngineConfig;
use crate::event::{Failure, TriggerStep};
use crate::ports::Ports;
use crate::versioned::WriteOutcome;

use super::{Fired, TimerKey, Trigger};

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
                key: TimerKey {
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
    pub(super) async fn serve_timer(&self, ports: &Ports, source: &TimerSource) {
        loop {
            let now = ports.clock.now().await;
            let (tick_at_millis, wait) = find_next_tick(now, source.every);
            ports.clock.sleep(wait).await;
            if self.claim_tick(ports, source, tick_at_millis).await {
                self.fire_timer(ports, source).await;
            }
        }
    }

    async fn claim_tick(&self, ports: &Ports, source: &TimerSource, tick_at_millis: u64) -> bool {
        let claimed = async {
            let stored = ports.timers.read(&source.key).await?;
            if stored.value.is_some_and(|last| last >= tick_at_millis) {
                return Ok(false);
            }
            let written = ports
                .timers
                .write(&source.key, stored.revision, &tick_at_millis)
                .await?;
            anyhow::Ok(matches!(written, WriteOutcome::Written(_)))
        };
        match claimed.await {
            Ok(claimed) => claimed,
            Err(error) => {
                let failed = TriggerStep::ClaimFailed(Failure::new("timer_claim_failed", error));
                self.observe_trigger(ports, source.planner_name, failed)
                    .await;
                false
            }
        }
    }

    async fn fire_timer(&self, ports: &Ports, source: &TimerSource) {
        let fired = self
            .fire_planner(ports, source.planner.as_ref(), Fired::Timer(source.timer))
            .await;
        if let Err(error) = fired {
            let failed = TriggerStep::PlanFailed {
                failure: Failure::new("plan_failed", error),
                retry_after: source.every,
            };
            self.observe_trigger(ports, source.planner_name, failed)
                .await;
        }
    }
}

fn find_next_tick(now: SystemTime, every: Duration) -> (u64, Duration) {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let every_millis = every.as_millis().max(1);
    let tick_at_millis = (since_epoch.as_millis() / every_millis + 1) * every_millis;
    let tick_at_millis = u64::try_from(tick_at_millis).unwrap_or(u64::MAX);
    let wait = Duration::from_millis(tick_at_millis).saturating_sub(since_epoch);
    (tick_at_millis, wait)
}
