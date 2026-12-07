use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;

use super::wait_for_stop;
use crate::builder::{Engine, ErasedPlanner, Registry};
use crate::config::EngineConfig;
use crate::event::{Failure, TriggerStep};
use crate::trigger::{Fired, TimerKey, Trigger};
use crate::versioned::WriteOutcome;

pub(crate) struct TimerSource {
    planner_name: &'static str,
    planner: Arc<dyn ErasedPlanner>,
    timer: &'static str,
    key: TimerKey,
    every: Duration,
}

pub(super) enum StartTick {
    NextBoundary,
    ImmediateIfFits { limit: Duration },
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
    pub(super) async fn serve_timer(&self, source: &TimerSource, stop: watch::Receiver<bool>) {
        self.serve_periodic(
            &source.key,
            source.every,
            StartTick::NextBoundary,
            stop,
            || self.fire_timer(source),
            |error| async move {
                let failure = Failure::new("timer_claim_failed", error);
                let failed = TriggerStep::ClaimFailed(failure);
                self.observe_trigger(source.planner_name, failed).await;
            },
        )
        .await;
    }

    pub(super) async fn serve_periodic<OnTick, OnTickFut, OnClaimError, OnClaimErrorFut>(
        &self,
        key: &TimerKey,
        every: Duration,
        start: StartTick,
        mut stop: watch::Receiver<bool>,
        mut on_tick: OnTick,
        mut on_claim_error: OnClaimError,
    ) where
        OnTick: FnMut() -> OnTickFut,
        OnTickFut: Future<Output = ()>,
        OnClaimError: FnMut(anyhow::Error) -> OnClaimErrorFut,
        OnClaimErrorFut: Future<Output = ()>,
    {
        let started = self.backend.clock.now().await;
        let (mut tick_at_millis, mut wait) = start.first_tick(started, every);

        while !*stop.borrow() {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                () = self.backend.clock.sleep(wait) => {}
            }
            match self.claim_tick(key, tick_at_millis).await {
                Ok(true) => on_tick().await,
                Ok(false) => {}
                Err(error) => on_claim_error(error).await,
            }
            let now = self.backend.clock.now().await;
            (tick_at_millis, wait) = find_next_tick(now, every);
        }
    }

    async fn claim_tick(&self, key: &TimerKey, tick_at_millis: u64) -> anyhow::Result<bool> {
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

impl StartTick {
    fn first_tick(self, now: SystemTime, every: Duration) -> (u64, Duration) {
        let (next_tick_at_millis, wait) = find_next_tick(now, every);
        match self {
            Self::NextBoundary => (next_tick_at_millis, wait),
            Self::ImmediateIfFits { limit } if wait < limit => (next_tick_at_millis, wait),
            Self::ImmediateIfFits { .. } => (find_current_tick(now, every), Duration::ZERO),
        }
    }
}

fn find_current_tick(now: SystemTime, every: Duration) -> u64 {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let every_millis = every.as_millis().max(1);
    let tick_at_millis = since_epoch.as_millis() / every_millis * every_millis;
    u64::try_from(tick_at_millis).unwrap_or(u64::MAX)
}

fn find_next_tick(now: SystemTime, every: Duration) -> (u64, Duration) {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let every_millis = every.as_millis().max(1);
    let tick_at_millis = (since_epoch.as_millis() / every_millis + 1) * every_millis;
    let tick_at_millis = u64::try_from(tick_at_millis).unwrap_or(u64::MAX);
    let wait = Duration::from_millis(tick_at_millis).saturating_sub(since_epoch);
    (tick_at_millis, wait)
}
