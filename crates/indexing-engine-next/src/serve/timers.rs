use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;

use super::wait_for_stop;
use crate::builder::{Engine, ErasedPlanner, Registry};
use crate::config::EngineConfig;
use crate::event::{Failure, TriggerStep};
use crate::versioned::WriteOutcome;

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
        while !*stop.borrow() {
            let now = self.backend.clock.now().await;
            let (tick_at_millis, wait) = find_next_tick(now, source.every);
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                () = self.backend.clock.sleep(wait) => {}
            }
            match self.claim_tick(&source.key, tick_at_millis).await {
                Ok(true) => self.fire_timer(source).await,
                Ok(false) => {}
                Err(error) => {
                    let failure = Failure::new("timer_claim_failed", error);
                    let failed = TriggerStep::ClaimFailed(failure);
                    self.observe_trigger(source.planner_name, failed).await;
                }
            }
        }
    }

    pub(super) async fn claim_tick(
        &self,
        key: &TimerKey,
        tick_at_millis: u64,
    ) -> anyhow::Result<bool> {
        let stored = self.backend.timers.read(key).await?;
        if stored.value.is_some_and(|last| last >= tick_at_millis) {
            return Ok(false);
        }
        let written = self
            .backend
            .timers
            .write(key, stored.revision, &tick_at_millis)
            .await?;
        Ok(matches!(written, WriteOutcome::Written(_)))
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

pub(super) fn find_current_tick(now: SystemTime, every: Duration) -> u64 {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let every_millis = every.as_millis().max(1);
    let tick_at_millis = since_epoch.as_millis() / every_millis * every_millis;
    u64::try_from(tick_at_millis).unwrap_or(u64::MAX)
}

pub(super) fn find_next_tick(now: SystemTime, every: Duration) -> (u64, Duration) {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let every_millis = every.as_millis().max(1);
    let tick_at_millis = (since_epoch.as_millis() / every_millis + 1) * every_millis;
    let tick_at_millis = u64::try_from(tick_at_millis).unwrap_or(u64::MAX);
    let wait = Duration::from_millis(tick_at_millis).saturating_sub(since_epoch);
    (tick_at_millis, wait)
}
