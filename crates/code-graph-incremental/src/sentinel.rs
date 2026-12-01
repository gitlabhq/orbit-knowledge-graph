//! Cooperative deadlines: hot loops call `check()`, and past the budget it
//! returns `Killed` and the caller unwinds.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;

/// A budget in time, or in `Meter` steps for runs that must kill at the
/// same point on every machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    Millis(u64),
    Steps(u64),
}

impl std::fmt::Display for Budget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Millis(ms) => write!(f, "{ms}ms"),
            Self::Steps(steps) => write!(f, "{steps} steps"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Budgets by the names pipeline.yaml gives them; a name without an
    /// entry is unbounded.
    pub budgets: BTreeMap<String, Budget>,
    pub max_files: usize,
    pub max_tree_depth: usize,
    pub max_cross_file_names: usize,
    pub max_manifest_bytes: u64,
    pub max_file_edges: usize,
}

impl Limits {
    pub const UNLIMITED: Self = Self {
        budgets: BTreeMap::new(),
        max_files: 0,
        max_tree_depth: 0,
        max_cross_file_names: 0,
        max_manifest_bytes: 0,
        max_file_edges: 0,
    };

    pub fn budget(&self, name: &str) -> Option<Budget> {
        self.budgets.get(name).copied()
    }

    pub fn with(mut self, name: &str, ms: u64) -> Self {
        self.budgets.insert(name.to_string(), Budget::Millis(ms));
        self
    }

    pub fn with_steps(mut self, name: &str, steps: u64) -> Self {
        self.budgets.insert(name.to_string(), Budget::Steps(steps));
        self
    }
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
    pub spent: Budget,
    pub budget: Option<Budget>,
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
            spent: Budget::Millis(0),
            budget: None,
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
        let (e, b) = (self.spent, self.budget.unwrap_or(Budget::Millis(u64::MAX)));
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
            (None, true) => write!(f, "{label} ran {e} against a {b} budget"),
            (None, false) => write!(f, "{path} ran {e} in {label} against a {b} budget"),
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

    fn spent(&self) -> Duration {
        match self {
            Self::Wall(started) => started.elapsed(),
            Self::Thread(_, cpu) => ThreadTime::now().as_duration().saturating_sub(*cpu),
        }
    }

    fn over(&self, budget: Duration) -> Option<Duration> {
        if self.elapsed() <= budget {
            return None;
        }
        let spent = self.spent();
        (spent > budget).then_some(spent)
    }
}

/// A step budget: the steps spent so far against the steps allowed.
#[derive(Clone)]
struct Steps {
    spent: Arc<AtomicU64>,
    limit: u64,
}

#[derive(Clone)]
pub struct Sentinel {
    started: Clock,
    time: Option<Duration>,
    /// This sentinel's step budget and its ancestors'; a step spends on each.
    steps: Vec<Steps>,
    label: &'static str,
    path: String,
    cancelled: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Sentinel {
    pub fn new(label: &'static str, path: &str, budget: Option<Budget>) -> Self {
        let mut sentinel = Self {
            started: Clock::Wall(Instant::now()),
            time: None,
            steps: Vec::new(),
            label,
            path: path.to_string(),
            cancelled: None,
        };
        match budget {
            Some(Budget::Millis(ms)) => sentinel.time = Some(Duration::from_millis(ms)),
            Some(Budget::Steps(limit)) => sentinel.steps.push(Steps {
                spent: Arc::default(),
                limit,
            }),
            None => {}
        }
        sentinel
    }

    pub fn disabled() -> Self {
        Self::new("", "", None)
    }

    pub fn child(&self, label: &'static str, path: &str, budget: Option<Budget>) -> Self {
        let mut child = Self::new(label, path, budget);
        if matches!(self.started, Clock::Thread(..)) {
            child = child.on_thread_cpu();
        }
        if let Some(parent) = self.time {
            let left = parent.saturating_sub(self.started.spent());
            child.time = Some(child.time.map_or(left, |time| time.min(left)));
        }
        child.steps.extend(self.steps.iter().cloned());
        child.cancelled = self.cancelled.clone();
        child
    }

    pub fn on_thread_cpu(mut self) -> Self {
        self.started = Clock::Thread(Instant::now(), ThreadTime::now().as_duration());
        self
    }

    pub fn with_cancellation(mut self, cancelled: Arc<dyn Fn() -> bool + Send + Sync>) -> Self {
        self.cancelled = Some(cancelled);
        self
    }

    /// Spends `steps` against every step budget, then checks.
    pub fn step(&self, steps: u64) -> Result<(), Killed> {
        for budget in &self.steps {
            budget.spent.fetch_add(steps, Relaxed);
        }
        self.check()
    }

    #[inline]
    pub fn check(&self) -> Result<(), Killed> {
        let over = self
            .steps
            .iter()
            .find_map(|budget| {
                let spent = budget.spent.load(Relaxed);
                (spent > budget.limit)
                    .then_some((Budget::Steps(spent), Budget::Steps(budget.limit)))
            })
            .or_else(|| {
                let time = self.time?;
                let spent = self.started.over(time)?;
                Some((
                    Budget::Millis(spent.as_millis() as u64),
                    Budget::Millis(time.as_millis() as u64),
                ))
            });
        let cancelled = self.cancelled.as_ref().is_some_and(|cancelled| cancelled());
        if over.is_some() || cancelled {
            let (spent, budget) = match over {
                Some((spent, budget)) => (spent, Some(budget)),
                None => (
                    Budget::Millis(self.started.elapsed().as_millis() as u64),
                    self.time
                        .map(|time| Budget::Millis(time.as_millis() as u64)),
                ),
            };
            return Err(Killed {
                cancelled,
                label: self.label.into(),
                path: self.path.clone(),
                family: None,
                spent,
                budget,
                stop: None,
            });
        }
        Ok(())
    }
}

/// Steps between checks of a `Meter`.
pub const CHECK_EVERY: u32 = 4096;

/// One run's budget as its loops see it: every step counts, every
/// `CHECK_EVERY`th spends the steps on the sentinels and checks them, and
/// the first kill sticks. Atomic so cursors holding it stay `Send` and
/// `Sync`.
pub struct Meter<'a> {
    budget: &'a Sentinel,
    file: &'a Sentinel,
    ticks: AtomicU32,
    spent: AtomicU32,
    stopped: AtomicBool,
    killed: Mutex<Option<Killed>>,
}

impl<'a> Meter<'a> {
    pub fn new(budget: &'a Sentinel, file: &'a Sentinel) -> Self {
        Self {
            budget,
            file,
            ticks: AtomicU32::new(0),
            spent: AtomicU32::new(0),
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

    /// Spends the steps counted since the last check and checks the
    /// sentinels now; whether the run goes on.
    pub fn check(&self) -> bool {
        let ticks = self.ticks.load(Relaxed);
        let steps = u64::from(ticks.wrapping_sub(self.spent.swap(ticks, Relaxed)));
        let file = match std::ptr::eq(self.budget, self.file) {
            true => Ok(()),
            false => self.file.step(steps),
        };
        let checked = self.budget.step(steps).and(file);
        if !self.killed()
            && let Err(killed) = checked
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
        let s = Sentinel::new("link", "a.py", Some(Budget::Millis(1)));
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
        let child = Sentinel::disabled().child("link", "a.py", None);
        assert!(child.check().is_ok());
    }

    #[test]
    fn unbounded_child_of_bounded_parent_still_trips() {
        let child = Sentinel::new("run", "", Some(Budget::Millis(1))).child("resolve", "", None);
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.check().is_err());
    }

    #[test]
    fn bounded_child_of_unbounded_parent_still_trips() {
        let child = Sentinel::disabled().child("link", "a.py", Some(Budget::Millis(1)));
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.check().is_err());
    }

    #[test]
    fn a_step_budget_trips_after_its_steps_and_bounds_its_children() {
        let run = Sentinel::new("run", "", Some(Budget::Steps(10)));
        let file = run.child("link", "a.py", Some(Budget::Millis(60_000)));
        assert!(file.step(10).is_ok());
        let k = file.step(1).unwrap_err();
        assert_eq!((k.label.as_ref(), k.spent), ("link", Budget::Steps(11)));
        assert_eq!(
            k.to_string(),
            "a.py ran 11 steps in link against a 10 steps budget"
        );
        assert!(run.check().is_err());
    }

    #[test]
    fn cancellation_trips_an_unbounded_sentinel() {
        let s = Sentinel::disabled().with_cancellation(Arc::new(|| true));
        assert!(s.check().unwrap_err().cancelled);
    }
}
