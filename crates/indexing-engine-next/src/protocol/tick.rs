use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) enum TickPhase {
    NextBoundary,
    ImmediateIfFits { limit: Duration },
    Following,
}

impl TickPhase {
    pub(crate) fn plan_next_wait(&mut self, now: SystemTime, every: Duration) -> (u64, Duration) {
        let phase = std::mem::replace(self, Self::Following);
        let (next_tick_at_millis, wait) = find_next_tick(now, every);
        match phase {
            Self::NextBoundary | Self::Following => (next_tick_at_millis, wait),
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
