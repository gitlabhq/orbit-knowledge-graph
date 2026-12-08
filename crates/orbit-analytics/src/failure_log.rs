use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

pub(crate) const FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FailureAction {
    LogFirst,
    Suppress,
    LogSummary {
        suppressed: u64,
        failing_for_secs: u64,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Recovery {
    pub failures: u64,
    pub failing_for_secs: u64,
}

struct Outage {
    since: Instant,
    last_failure: Instant,
    last_logged: Instant,
    suppressed: u64,
    failures: u64,
}

pub(crate) struct FailureLog {
    interval: Duration,
    is_failing: AtomicBool,
    outage: Mutex<Option<Outage>>,
}

impl FailureLog {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            interval,
            is_failing: AtomicBool::new(false),
            outage: Mutex::new(None),
        }
    }

    pub(crate) fn record_failure(&self, now: Instant) -> FailureAction {
        let mut outage = self.outage.lock();
        let Some(outage) = outage.as_mut() else {
            *outage = Some(Outage {
                since: now,
                last_failure: now,
                last_logged: now,
                suppressed: 0,
                failures: 1,
            });
            self.is_failing.store(true, Ordering::Release);
            return FailureAction::LogFirst;
        };

        outage.failures += 1;
        outage.last_failure = now;
        if now.saturating_duration_since(outage.last_logged) < self.interval {
            outage.suppressed += 1;
            return FailureAction::Suppress;
        }

        outage.last_logged = now;
        FailureAction::LogSummary {
            suppressed: std::mem::take(&mut outage.suppressed),
            failing_for_secs: now.saturating_duration_since(outage.since).as_secs(),
        }
    }

    pub(crate) fn record_success(&self, now: impl FnOnce() -> Instant) -> Option<Recovery> {
        if !self.is_failing.load(Ordering::Acquire) {
            return None;
        }
        let mut outage = self.outage.lock();
        let quiet_for = now().saturating_duration_since(outage.as_ref()?.last_failure);
        if quiet_for < self.interval {
            return None;
        }
        let ended = outage.take()?;
        self.is_failing.store(false, Ordering::Release);
        Some(Recovery {
            failures: ended.failures,
            failing_for_secs: ended
                .last_failure
                .saturating_duration_since(ended.since)
                .as_secs(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(60);

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn first_failure_logs_once() {
        let log = FailureLog::new(INTERVAL);
        let start = Instant::now();

        assert_eq!(log.record_failure(start), FailureAction::LogFirst);
        assert_eq!(log.record_failure(start), FailureAction::Suppress);
    }

    #[test]
    fn failures_inside_the_interval_are_suppressed() {
        let log = FailureLog::new(INTERVAL);
        let start = Instant::now();

        log.record_failure(start);
        for i in 1..=11 {
            assert_eq!(
                log.record_failure(start + secs(i * 5)),
                FailureAction::Suppress
            );
        }
    }

    #[test]
    fn summary_after_the_interval_carries_counts_and_starts_a_new_window() {
        let log = FailureLog::new(INTERVAL);
        let start = Instant::now();

        log.record_failure(start);
        for i in 1..=5 {
            log.record_failure(start + secs(i * 10));
        }

        assert_eq!(
            log.record_failure(start + secs(60)),
            FailureAction::LogSummary {
                suppressed: 5,
                failing_for_secs: 60,
            }
        );
        assert_eq!(
            log.record_failure(start + secs(70)),
            FailureAction::Suppress
        );
        assert_eq!(
            log.record_failure(start + secs(125)),
            FailureAction::LogSummary {
                suppressed: 1,
                failing_for_secs: 125,
            }
        );
    }

    #[test]
    fn a_success_inside_the_interval_after_a_failure_is_not_a_recovery() {
        let log = FailureLog::new(INTERVAL);
        let start = Instant::now();

        log.record_failure(start);

        assert_eq!(log.record_success(|| start + secs(1)), None);
        assert_eq!(log.record_success(|| start + secs(59)), None);
    }

    #[test]
    fn recovery_logs_once_after_a_full_interval_without_failures() {
        let log = FailureLog::new(INTERVAL);
        let start = Instant::now();

        log.record_failure(start);
        log.record_failure(start + secs(30));
        log.record_failure(start + secs(61));

        assert_eq!(log.record_success(|| start + secs(90)), None);
        assert_eq!(
            log.record_success(|| start + secs(121)),
            Some(Recovery {
                failures: 3,
                failing_for_secs: 61,
            })
        );
        assert_eq!(log.record_success(|| start + secs(122)), None);
    }

    #[test]
    fn a_failure_after_a_recovery_starts_a_new_outage() {
        let log = FailureLog::new(INTERVAL);
        let start = Instant::now();

        log.record_failure(start);
        assert!(log.record_success(|| start + secs(60)).is_some());

        assert_eq!(
            log.record_failure(start + secs(61)),
            FailureAction::LogFirst
        );
        assert_eq!(
            log.record_success(|| start + secs(121)),
            Some(Recovery {
                failures: 1,
                failing_for_secs: 0,
            })
        );
    }

    #[test]
    fn a_full_queue_that_drains_every_5s_is_one_outage() {
        let log = FailureLog::new(INTERVAL);
        let start = Instant::now();
        let mut first_logs = 0;
        let mut summaries = Vec::new();
        let mut recoveries = Vec::new();

        for second in 0..180 {
            let at = start + secs(second);
            if second % 5 == 0 {
                recoveries.extend(log.record_success(|| at));
            }
            match log.record_failure(at) {
                FailureAction::LogFirst => first_logs += 1,
                FailureAction::LogSummary {
                    failing_for_secs, ..
                } => summaries.push(failing_for_secs),
                FailureAction::Suppress => {}
            }
        }

        assert_eq!(first_logs, 1);
        assert_eq!(summaries, vec![60, 120]);
        assert_eq!(recoveries, vec![]);

        assert_eq!(log.record_success(|| start + secs(200)), None);
        assert_eq!(
            log.record_success(|| start + secs(239)),
            Some(Recovery {
                failures: 180,
                failing_for_secs: 179,
            })
        );
    }

    #[test]
    fn a_zero_interval_logs_every_failure_and_recovery() {
        let log = FailureLog::new(Duration::ZERO);
        let start = Instant::now();

        assert_eq!(log.record_failure(start), FailureAction::LogFirst);
        assert_eq!(
            log.record_failure(start + secs(1)),
            FailureAction::LogSummary {
                suppressed: 0,
                failing_for_secs: 1,
            }
        );
        assert!(log.record_success(|| start + secs(1)).is_some());
        assert_eq!(log.record_failure(start + secs(2)), FailureAction::LogFirst);
    }

    #[test]
    fn success_without_failures_logs_nothing() {
        let log = FailureLog::new(INTERVAL);

        assert_eq!(log.record_success(Instant::now), None);
    }

    #[test]
    fn concurrent_failures_log_first_exactly_once() {
        let log = std::sync::Arc::new(FailureLog::new(INTERVAL));
        let start = Instant::now();

        let firsts: usize = (0..8)
            .map(|_| {
                let log = log.clone();
                std::thread::spawn(move || {
                    (0..100)
                        .filter(|_| log.record_failure(start) == FailureAction::LogFirst)
                        .count()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .sum();

        assert_eq!(firsts, 1);
    }
}
