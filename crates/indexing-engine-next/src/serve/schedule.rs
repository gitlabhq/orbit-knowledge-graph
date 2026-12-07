use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;

use super::wait_for_stop;
use crate::backend::Backend;
use crate::trigger::TimerKey;
use crate::versioned::WriteOutcome;

pub(super) struct Schedule {
    key: TimerKey,
    every: Duration,
    phase: Phase,
}

pub(super) enum Tick {
    Claimed,
    ClaimFailed(anyhow::Error),
}

enum Phase {
    NextBoundary,
    ImmediateIfFits { limit: Duration },
    Following,
}

impl Schedule {
    pub(super) fn from_next_boundary(key: TimerKey, every: Duration) -> Self {
        Self {
            key,
            every,
            phase: Phase::NextBoundary,
        }
    }

    pub(super) fn from_now_if_fits(key: TimerKey, every: Duration, limit: Duration) -> Self {
        Self {
            key,
            every,
            phase: Phase::ImmediateIfFits { limit },
        }
    }

    pub(super) async fn wait_for_tick(
        &mut self,
        backend: &Backend,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<Tick> {
        while !*stop.borrow() {
            let now = backend.clock.now().await;
            let (tick_at_millis, wait) = self.plan_next_wait(now);
            tokio::select! {
                biased;
                () = wait_for_stop(stop) => return None,
                () = backend.clock.sleep(wait) => {}
            }
            match claim_tick(backend, &self.key, tick_at_millis).await {
                Ok(true) => return Some(Tick::Claimed),
                Ok(false) => continue,
                Err(error) => return Some(Tick::ClaimFailed(error)),
            }
        }
        None
    }

    fn plan_next_wait(&mut self, now: SystemTime) -> (u64, Duration) {
        let phase = std::mem::replace(&mut self.phase, Phase::Following);
        let (next_tick_at_millis, wait) = find_next_tick(now, self.every);
        match phase {
            Phase::NextBoundary | Phase::Following => (next_tick_at_millis, wait),
            Phase::ImmediateIfFits { limit } if wait < limit => (next_tick_at_millis, wait),
            Phase::ImmediateIfFits { .. } => (find_current_tick(now, self.every), Duration::ZERO),
        }
    }
}

async fn claim_tick(
    backend: &Backend,
    key: &TimerKey,
    tick_at_millis: u64,
) -> anyhow::Result<bool> {
    let stored = backend.timers.read(key).await?;
    if stored.value.is_some_and(|last| last >= tick_at_millis) {
        return Ok(false);
    }
    let written = backend
        .timers
        .write(key, stored.revision, &tick_at_millis)
        .await?;
    Ok(matches!(written, WriteOutcome::Written(_)))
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
