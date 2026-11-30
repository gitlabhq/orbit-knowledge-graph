//! Cooperative deadlines: hot loops call `check()`, and past the budget it
//! returns `Killed` and the caller unwinds.

use std::borrow::Cow;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_files: usize,
    pub cross_file_resolve_ms: u64,
    pub file_parse_ms: u64,
    pub file_rewrite_ms: u64,
    pub file_link_ms: u64,
    pub file_resolve_ms: u64,
    pub total_ms: u64,
    pub max_tree_depth: usize,
    pub max_cross_file_names: usize,
    pub max_manifest_bytes: u64,
    pub max_file_edges: usize,
}

impl Limits {
    /// A budget in milliseconds by its field name, as `pipeline.yaml` names it.
    pub fn ms(&self, name: &str) -> Option<u64> {
        Some(match name {
            "cross_file_resolve_ms" => self.cross_file_resolve_ms,
            "file_parse_ms" => self.file_parse_ms,
            "file_rewrite_ms" => self.file_rewrite_ms,
            "file_link_ms" => self.file_link_ms,
            "file_resolve_ms" => self.file_resolve_ms,
            "total_ms" => self.total_ms,
            _ => return None,
        })
    }
}

impl Limits {
    pub const UNLIMITED: Self = Self {
        max_files: 0,
        cross_file_resolve_ms: u64::MAX,
        file_parse_ms: u64::MAX,
        file_rewrite_ms: u64::MAX,
        file_link_ms: u64::MAX,
        file_resolve_ms: u64::MAX,
        total_ms: u64::MAX,
        max_tree_depth: 0,
        max_cross_file_names: 0,
        max_manifest_bytes: 0,
        max_file_edges: 0,
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Reached { observed: usize, cap: usize },
    Below { left: usize, reserve: usize },
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Killed {
    pub cancelled: bool,
    pub label: Cow<'static, str>,
    pub path: String,
    pub family: Option<crate::language::SupportLang>,
    pub elapsed: Duration,
    pub budget: Duration,
    pub stop: Option<Stop>,
}

impl Killed {
    pub fn limit(
        label: impl Into<Cow<'static, str>>,
        path: &str,
        observed: usize,
        cap: usize,
    ) -> Self {
        Self::stopped(label, path, Stop::Reached { observed, cap })
    }

    pub fn stopped(label: impl Into<Cow<'static, str>>, path: &str, stop: Stop) -> Self {
        Self {
            cancelled: false,
            label: label.into(),
            path: path.to_string(),
            family: None,
            elapsed: Duration::ZERO,
            budget: Duration::ZERO,
            stop: Some(stop),
        }
    }
}

impl std::fmt::Display for Killed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.cancelled {
            return write!(f, "{} cancelled", self.label);
        }
        let (label, path) = (&self.label, &self.path);
        let (e, b) = (self.elapsed.as_millis(), self.budget.as_millis());
        match (self.stop, path.is_empty()) {
            (Some(Stop::Reached { observed, cap }), true) => {
                write!(f, "{label} reached {observed} against a limit of {cap}")
            }
            (Some(Stop::Reached { observed, cap }), false) => write!(
                f,
                "{path} reached {observed} in {label} against a limit of {cap}"
            ),
            (Some(Stop::Below { left, reserve }), true) => write!(
                f,
                "{label} had {left} bytes left against a reserve of {reserve}"
            ),
            (Some(Stop::Below { left, reserve }), false) => write!(
                f,
                "{path} had {left} bytes of {label} left against a reserve of {reserve}"
            ),
            (Some(Stop::Failed), true) => write!(f, "{label} returned no result"),
            (Some(Stop::Failed), false) => write!(f, "{label} returned no result for {path}"),
            (None, true) => write!(f, "{label} ran {e}ms against a {b}ms budget"),
            (None, false) => write!(f, "{path} ran {e}ms in {label} against a {b}ms budget"),
        }
    }
}

impl std::error::Error for Killed {}

#[derive(Clone, Copy)]
enum Clock {
    Wall(Instant),
    Thread(Instant, Duration),
}

impl Clock {
    fn elapsed(&self) -> Duration {
        match self {
            Self::Wall(started) | Self::Thread(started, _) => started.elapsed(),
        }
    }

    fn over(&self, budget: Duration) -> Option<Duration> {
        let wall = self.elapsed();
        let spent = match self {
            _ if wall <= budget => return None,
            Self::Wall(_) => wall,
            Self::Thread(_, cpu) => ThreadTime::now().as_duration().saturating_sub(*cpu),
        };
        (spent > budget).then_some(spent)
    }
}

/// `u64::MAX` means no deadline.
#[derive(Clone)]
pub struct Sentinel {
    started: Clock,
    budget: Duration,
    unbounded: bool,
    label: &'static str,
    path: String,
    cancelled: Option<std::sync::Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Sentinel {
    pub fn new(label: &'static str, path: &str, budget_ms: u64) -> Self {
        Self {
            started: Clock::Wall(Instant::now()),
            budget: Duration::from_millis(budget_ms),
            unbounded: budget_ms == u64::MAX,
            label,
            path: path.to_string(),
            cancelled: None,
        }
    }

    pub fn disabled() -> Self {
        Self::new("", "", u64::MAX)
    }

    pub fn child(&self, label: &'static str, path: &str, budget_ms: u64) -> Self {
        let mut child = Self::new(label, path, budget_ms);
        child.budget = child
            .budget
            .min(self.budget.saturating_sub(self.started.elapsed()));
        child.unbounded &= self.unbounded;
        child.cancelled = self.cancelled.clone();
        child
    }

    pub fn on_thread_cpu(mut self) -> Self {
        self.started = Clock::Thread(Instant::now(), ThreadTime::now().as_duration());
        self
    }

    pub fn with_cancellation(
        mut self,
        cancelled: std::sync::Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        self.cancelled = Some(cancelled);
        self
    }

    #[inline]
    pub fn check(&self) -> Result<(), Killed> {
        let over = if self.unbounded {
            None
        } else {
            self.started.over(self.budget)
        };
        let cancelled = self.cancelled.as_ref().is_some_and(|cancelled| cancelled());
        if over.is_some() || cancelled {
            return Err(Killed {
                cancelled,
                label: self.label.into(),
                path: self.path.clone(),
                family: None,
                elapsed: over.unwrap_or_else(|| self.started.elapsed()),
                budget: self.budget,
                stop: None,
            });
        }
        Ok(())
    }
}

/// Steps between clock reads of a `Meter`.
const CHECK_EVERY: u32 = 4096;

/// One run's budget as its loops see it: every step counts, every
/// `CHECK_EVERY`th checks the sentinels, and the first kill sticks.
/// Atomic so cursors holding it stay `Send` and `Sync`.
pub struct Meter<'a> {
    budget: &'a Sentinel,
    file: &'a Sentinel,
    ticks: AtomicU32,
    stopped: AtomicBool,
    killed: Mutex<Option<Killed>>,
}

impl<'a> Meter<'a> {
    pub fn new(budget: &'a Sentinel, file: &'a Sentinel) -> Self {
        Self {
            budget,
            file,
            ticks: AtomicU32::new(0),
            stopped: AtomicBool::new(false),
            killed: Mutex::new(None),
        }
    }

    /// Counts a step; whether the run goes on.
    #[inline]
    pub fn tick(&self) -> bool {
        let ticks = self.ticks.load(Relaxed).wrapping_add(1);
        self.ticks.store(ticks, Relaxed);
        match ticks % CHECK_EVERY {
            0 => self.check(),
            _ => !self.killed(),
        }
    }

    /// Checks the sentinels now; whether the run goes on.
    pub fn check(&self) -> bool {
        if !self.killed()
            && let Err(killed) = self.budget.check().and_then(|()| self.file.check())
        {
            self.kill(killed);
        }
        !self.killed()
    }

    pub fn kill(&self, killed: Killed) {
        self.lock().get_or_insert(killed);
        self.stopped.store(true, Relaxed);
    }

    #[inline]
    pub fn killed(&self) -> bool {
        self.stopped.load(Relaxed)
    }

    pub fn take(&self) -> Option<Killed> {
        self.stopped.store(false, Relaxed);
        self.lock().take()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Killed>> {
        self.killed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// `items`, ending early once the run is killed.
    pub fn each<I: IntoIterator>(
        &self,
        items: I,
    ) -> impl Iterator<Item = I::Item> + use<'_, 'a, I> {
        items.into_iter().take_while(move |_| self.tick())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stop_reports_the_values_it_saw() {
        let texts = [
            Killed::limit("depth", "a.py", 1_100, 1_024),
            Killed::stopped(
                "stack",
                "a.py",
                Stop::Below {
                    left: 1_000,
                    reserve: 2_000,
                },
            ),
            Killed::stopped("parse", "a.py", Stop::Failed),
        ]
        .map(|killed| killed.to_string());
        assert_eq!(
            texts,
            [
                "a.py reached 1100 in depth against a limit of 1024",
                "a.py had 1000 bytes of stack left against a reserve of 2000",
                "parse returned no result for a.py",
            ]
        );
    }

    #[test]
    fn trips_after_its_budget() {
        let s = Sentinel::new("link", "a.py", 1);
        assert!(s.check().is_ok());
        std::thread::sleep(Duration::from_millis(3));
        let k = s.check().unwrap_err();
        assert_eq!((k.label.as_ref(), k.path.as_str()), ("link", "a.py"));
    }

    #[test]
    fn disabled_never_trips() {
        assert!(Sentinel::disabled().check().is_ok());
    }

    #[test]
    fn unbounded_child_of_unbounded_parent_never_trips_on_time() {
        let child = Sentinel::disabled().child("link", "a.py", u64::MAX);
        assert!(child.check().is_ok());
    }

    #[test]
    fn unbounded_child_of_bounded_parent_still_trips() {
        let child = Sentinel::new("run", "", 1).child("resolve", "", u64::MAX);
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.check().is_err());
    }

    #[test]
    fn bounded_child_of_unbounded_parent_still_trips() {
        let child = Sentinel::disabled().child("link", "a.py", 1);
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.check().is_err());
    }

    #[test]
    fn cancellation_trips_an_unbounded_sentinel() {
        let s = Sentinel::disabled().with_cancellation(std::sync::Arc::new(|| true));
        assert!(s.check().unwrap_err().cancelled);
    }
}
