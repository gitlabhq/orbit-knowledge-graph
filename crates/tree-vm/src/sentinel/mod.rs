pub(crate) mod config;

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;

use crate::sentinel::config::Config;

#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum Kill {
    Cancelled,
    Timeout { spent: Budget, budget: Budget },
    Reached { observed: usize, cap: usize },
    Below { left: usize, reserve: usize },
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Killed {
    pub label: Cow<'static, str>,
    pub path: String,
    pub kill: Kill,
}

impl Killed {
    pub fn new(label: impl Into<Cow<'static, str>>, path: &str, kill: Kill) -> Self {
        Self {
            label: label.into(),
            path: path.to_string(),
            kill,
        }
    }
}

impl std::fmt::Display for Killed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (label, path) = (&self.label, &self.path);
        match (self.kill, path.is_empty()) {
            (Kill::Cancelled, _) => write!(f, "{label} cancelled"),
            (Kill::Reached { observed, cap }, _) => reached(f, label, path, observed, cap),
            (Kill::Below { left, reserve }, true) => write!(
                f,
                "{label} had {left} bytes left against a reserve of {reserve}"
            ),
            (Kill::Below { left, reserve }, false) => write!(
                f,
                "{path} had {left} bytes of {label} left against a reserve of {reserve}"
            ),
            (Kill::Failed, true) => write!(f, "{label} returned no result"),
            (Kill::Failed, false) => write!(f, "{label} returned no result for {path}"),
            (Kill::Timeout { spent, budget }, true) => {
                write!(f, "{label} ran {spent} against a {budget} budget")
            }
            (Kill::Timeout { spent, budget }, false) => {
                write!(f, "{path} ran {spent} in {label} against a {budget} budget")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cut {
    pub label: Cow<'static, str>,
    pub path: String,
    pub observed: usize,
    pub cap: usize,
}

impl Cut {
    pub fn new(
        label: impl Into<Cow<'static, str>>,
        path: &str,
        observed: usize,
        cap: usize,
    ) -> Self {
        Self {
            label: label.into(),
            path: path.to_string(),
            observed,
            cap,
        }
    }
}

impl std::fmt::Display for Cut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        reached(f, &self.label, &self.path, self.observed, self.cap)
    }
}

fn reached(
    f: &mut std::fmt::Formatter<'_>,
    label: &str,
    path: &str,
    observed: usize,
    cap: usize,
) -> std::fmt::Result {
    match path.is_empty() {
        true => write!(f, "{label} reached {observed} against a limit of {cap}"),
        false => write!(
            f,
            "{path} reached {observed} in {label} against a limit of {cap}"
        ),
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

#[derive(Clone)]
struct Steps {
    spent: Arc<AtomicU64>,
    limit: u64,
}

#[derive(Clone)]
pub struct Sentinel {
    started: Clock,
    time: Option<Duration>,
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

    pub fn steps_spent(&self) -> u64 {
        self.steps
            .first()
            .map_or(0, |budget| budget.spent.load(Relaxed))
    }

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
        let kill = match over {
            _ if cancelled => Kill::Cancelled,
            Some((spent, budget)) => Kill::Timeout { spent, budget },
            None => return Ok(()),
        };
        Err(Killed::new(self.label, &self.path, kill))
    }
}

#[derive(Clone)]
pub struct Limits {
    pub(crate) run: Sentinel,
    input: Option<(&'static str, String)>,
}

pub trait Meter: Sync {
    fn check(&self) -> Result<(), Killed>;
    fn step(&self, steps: u64) -> Result<(), Killed>;
    fn steps_spent(&self) -> u64;
}

impl Meter for Sentinel {
    fn check(&self) -> Result<(), Killed> {
        Sentinel::check(self)
    }

    fn step(&self, steps: u64) -> Result<(), Killed> {
        Sentinel::step(self, steps)
    }

    fn steps_spent(&self) -> u64 {
        Sentinel::steps_spent(self)
    }
}

impl Meter for Limits {
    fn check(&self) -> Result<(), Killed> {
        self.run.check()
    }

    fn step(&self, steps: u64) -> Result<(), Killed> {
        self.run.step(steps)
    }

    fn steps_spent(&self) -> u64 {
        self.run.steps_spent()
    }
}

pub(crate) enum Of<'a> {
    Scope,
    Tree(&'a str),
    Input(&'a str),
}

impl Limits {
    pub fn of(config: &Config) -> Self {
        Self::none().derive(config, "run", Some("total_ms"), Of::Scope)
    }

    pub fn none() -> Self {
        Self::from(Sentinel::disabled())
    }

    pub fn steps(limit: u64) -> Self {
        Self::from(Sentinel::new("run", "", Some(Budget::Steps(limit))))
    }

    pub fn cancel(self, when: Arc<dyn Fn() -> bool + Send + Sync>) -> Self {
        Limits {
            run: self.run.with_cancellation(when),
            ..self
        }
    }

    pub fn per_input(self, label: &'static str, key: &str) -> Self {
        Limits {
            input: Some((label, key.to_string())),
            ..self
        }
    }

    pub fn for_input(&self, config: &Config, path: &str) -> Self {
        match &self.input {
            Some((label, key)) => self.derive(config, label, Some(key), Of::Input(path)),
            None => self.clone(),
        }
    }

    fn from(run: Sentinel) -> Self {
        Limits { run, input: None }
    }

    pub(crate) fn derive(
        &self,
        config: &Config,
        label: &'static str,
        key: Option<&str>,
        of: Of<'_>,
    ) -> Self {
        let budget = key.and_then(|key| config.budgets.get(key).copied());
        Limits {
            run: match of {
                Of::Scope => self.run.child(label, "", budget),
                Of::Tree(path) => Sentinel::new(label, path, budget).on_thread_cpu(),
                Of::Input(path) => self.run.child(label, path, budget).on_thread_cpu(),
            },
            input: self.input.clone(),
        }
    }
}

pub const CHECK_EVERY: u32 = 4096;

pub struct TreeMeter<'a> {
    budget: &'a Sentinel,
    tree: &'a Sentinel,
    ticks: AtomicU32,
    spent: AtomicU32,
    stopped: AtomicBool,
    state: Mutex<MeterState>,
}

enum MeterState {
    Running,
    Killed(Killed),
    Reported,
}

impl<'a> TreeMeter<'a> {
    pub fn new(budget: &'a Sentinel, tree: &'a Sentinel) -> Self {
        Self {
            budget,
            tree,
            ticks: AtomicU32::new(0),
            spent: AtomicU32::new(0),
            stopped: AtomicBool::new(false),
            state: Mutex::new(MeterState::Running),
        }
    }

    #[inline]
    pub fn tick(&self) -> bool {
        let ticks = self.ticks.load(Relaxed).wrapping_add(1);
        self.ticks.store(ticks, Relaxed);
        match ticks % CHECK_EVERY {
            0 => self.check(),
            _ => !self.killed(),
        }
    }

    pub fn check(&self) -> bool {
        let ticks = self.ticks.load(Relaxed);
        let steps = u64::from(ticks.wrapping_sub(self.spent.swap(ticks, Relaxed)));
        let tree = match std::ptr::eq(self.budget, self.tree) {
            true => Ok(()),
            false => self.tree.step(steps),
        };
        let checked = self.budget.step(steps).and(tree);
        if !self.killed()
            && let Err(killed) = checked
        {
            self.kill(killed);
        }
        !self.killed()
    }

    pub fn steps(&self) -> u64 {
        u64::from(self.ticks.load(Relaxed))
    }

    pub fn kill(&self, killed: Killed) {
        let mut state = self.lock();
        if let MeterState::Running = *state {
            *state = MeterState::Killed(killed);
            self.stopped.store(true, Relaxed);
        }
    }

    #[inline]
    pub fn killed(&self) -> bool {
        self.stopped.load(Relaxed)
    }

    pub fn take(&self) -> Option<Killed> {
        let mut state = self.lock();
        match std::mem::replace(&mut *state, MeterState::Reported) {
            MeterState::Killed(killed) => Some(killed),
            MeterState::Running => {
                *state = MeterState::Running;
                None
            }
            MeterState::Reported => None,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MeterState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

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
            Cut::new("depth", "a.py", 1_100, 1_024).to_string(),
            Killed::new(
                "stack",
                "a.py",
                Kill::Below {
                    left: 1_000,
                    reserve: 2_000,
                },
            )
            .to_string(),
            Killed::new("parse", "a.py", Kill::Failed).to_string(),
        ];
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
        let s = Sentinel::new("walk", "a.py", Some(Budget::Millis(1)));
        assert!(s.check().is_ok());
        std::thread::sleep(Duration::from_millis(3));
        let k = s.check().unwrap_err();
        assert_eq!((k.label.as_ref(), k.path.as_str()), ("walk", "a.py"));
    }

    #[test]
    fn disabled_never_trips() {
        assert!(Sentinel::disabled().check().is_ok());
    }

    #[test]
    fn unbounded_child_of_unbounded_parent_never_trips_on_time() {
        let child = Sentinel::disabled().child("walk", "a.py", None);
        assert!(child.check().is_ok());
    }

    #[test]
    fn unbounded_child_of_bounded_parent_still_trips() {
        let child = Sentinel::new("run", "", Some(Budget::Millis(1))).child("group", "", None);
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.check().is_err());
    }

    #[test]
    fn bounded_child_of_unbounded_parent_still_trips() {
        let child = Sentinel::disabled().child("walk", "a.py", Some(Budget::Millis(1)));
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.check().is_err());
    }

    #[test]
    fn a_step_budget_trips_after_its_steps_and_bounds_its_children() {
        let run = Sentinel::new("run", "", Some(Budget::Steps(10)));
        let tree = run.child("walk", "a.py", Some(Budget::Millis(60_000)));
        assert!(tree.step(10).is_ok());
        let k = tree.step(1).unwrap_err();
        assert_eq!(
            (k.label.as_ref(), k.kill),
            (
                "walk",
                Kill::Timeout {
                    spent: Budget::Steps(11),
                    budget: Budget::Steps(10)
                }
            )
        );
        assert_eq!(
            k.to_string(),
            "a.py ran 11 steps in walk against a 10 steps budget"
        );
        assert!(run.check().is_err());
    }

    #[test]
    fn cancellation_trips_an_unbounded_sentinel() {
        let s = Sentinel::disabled().with_cancellation(Arc::new(|| true));
        assert_eq!(s.check().unwrap_err().kill, Kill::Cancelled);
    }
}
