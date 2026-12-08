use std::time::{Duration, SystemTime};

use tokio::sync::watch;

use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::store::{TimerKey, WriteOutcome};
use crate::protocol::tick::TickPhase;

pub(super) struct Schedule {
    key: TimerKey,
    every: Duration,
    phase: TickPhase,
}

pub(super) enum Tick {
    Claimed,
    ClaimFailed(anyhow::Error),
}

impl Schedule {
    pub(super) fn from_next_boundary(key: TimerKey, every: Duration) -> Self {
        Self {
            key,
            every,
            phase: TickPhase::NextBoundary,
        }
    }

    pub(super) fn from_now_if_fits(key: TimerKey, every: Duration, limit: Duration) -> Self {
        Self {
            key,
            every,
            phase: TickPhase::ImmediateIfFits { limit },
        }
    }

    pub(super) async fn wait_for_tick(
        &mut self,
        backend: &Backend,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<Tick> {
        while !*stop.borrow() {
            let now = backend.clock.now().await;
            let (tick_at_millis, wait) = self.phase.plan_next_wait(now, self.every);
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
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitOutcome {
    Elapsed,
    Stopped,
}

pub(crate) async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
}

pub(crate) async fn sleep_or_stop(
    clock: &dyn Clock,
    stop: &mut watch::Receiver<bool>,
    duration: Duration,
) -> WaitOutcome {
    tokio::select! {
        biased;
        () = wait_for_stop(stop) => WaitOutcome::Stopped,
        () = clock.sleep(duration) => WaitOutcome::Elapsed,
    }
}

pub(crate) fn elapsed_since(started: SystemTime, now: SystemTime) -> Duration {
    now.duration_since(started).unwrap_or_default()
}

pub(crate) fn time_until(target: SystemTime, now: SystemTime) -> Duration {
    target.duration_since(now).unwrap_or_default()
}

pub(crate) fn remaining_until(deadline: SystemTime, now: SystemTime) -> Option<Duration> {
    deadline
        .duration_since(now)
        .ok()
        .filter(|duration| !duration.is_zero())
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
