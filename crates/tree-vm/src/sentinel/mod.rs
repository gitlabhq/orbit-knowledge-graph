pub(crate) mod config;
pub(crate) mod schedule;

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;

use crate::sentinel::config::Config;

#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum Axis {
    Millis,
    Steps,
    Count,
    Bytes,
    Cancel,
    Fail,
}

impl Axis {
    pub(crate) fn show(self, n: u64) -> String {
        match self {
            Self::Millis => format!("{n}ms"),
            Self::Steps => format!("{n} steps"),
            _ => n.to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stop {
    pub label: Cow<'static, str>,
    pub name: String,
    pub axis: Axis,
    pub spent: u64,
    pub limit: u64,
    pub fatal: bool,
    /// The slot of the tree whose meter raised it; none for a scope's.
    pub tree: Option<u32>,
}

impl Stop {
    pub fn new(
        label: impl Into<Cow<'static, str>>,
        name: &str,
        axis: Axis,
        spent: u64,
        limit: u64,
    ) -> Self {
        Self {
            label: label.into(),
            name: name.to_string(),
            axis,
            spent,
            limit,
            fatal: true,
            tree: None,
        }
    }

    pub fn cut(label: impl Into<Cow<'static, str>>, name: &str, spent: u64, limit: u64) -> Self {
        Self {
            fatal: false,
            ..Self::new(label, name, Axis::Count, spent, limit)
        }
    }
}

impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (label, path, spent, limit) = (&self.label, &self.name, self.spent, self.limit);
        match (self.axis, path.is_empty()) {
            (Axis::Cancel, _) => write!(f, "{label} cancelled"),
            (Axis::Count, true) => write!(f, "{label} reached {spent} against a limit of {limit}"),
            (Axis::Count, false) => write!(
                f,
                "{path} reached {spent} in {label} against a limit of {limit}"
            ),
            (Axis::Bytes, true) => write!(
                f,
                "{label} had {spent} bytes left against a reserve of {limit}"
            ),
            (Axis::Bytes, false) => write!(
                f,
                "{path} had {spent} bytes of {label} left against a reserve of {limit}"
            ),
            (Axis::Fail, true) => write!(f, "{label} returned no result"),
            (Axis::Fail, false) => write!(f, "{label} returned no result for {path}"),
            (axis, true) => write!(
                f,
                "{label} ran {} against a {} budget",
                axis.show(spent),
                axis.show(limit)
            ),
            (axis, false) => write!(
                f,
                "{path} ran {} in {label} against a {} budget",
                axis.show(spent),
                axis.show(limit)
            ),
        }
    }
}

impl std::error::Error for Stop {}

#[derive(Clone, Copy)]
enum Clock {
    Wall(Instant),
    Thread(Instant, Duration),
}

impl Clock {
    fn spent(&self) -> Duration {
        match self {
            Self::Wall(started) => started.elapsed(),
            Self::Thread(_, cpu) => ThreadTime::now().as_duration().saturating_sub(*cpu),
        }
    }

    fn over(&self, budget: Duration) -> Option<Duration> {
        let (Self::Wall(started) | Self::Thread(started, _)) = self;
        if started.elapsed() <= budget {
            return None;
        }
        let spent = self.spent();
        (spent > budget).then_some(spent)
    }
}

enum Latch {
    Running,
    Stopped(Stop),
    Reported,
}

const CHECK_EVERY: u32 = 4096;

pub struct Meter {
    label: &'static str,
    path: String,
    tree: Option<u32>,
    clock: Clock,
    time: Option<Duration>,
    steps: Vec<(Arc<AtomicU64>, u64)>,
    cancel: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    scope: Option<Box<Meter>>,
    ticks: AtomicU32,
    flushed: AtomicU32,
    stopped: AtomicBool,
    latch: Mutex<Latch>,
}

impl Clone for Meter {
    fn clone(&self) -> Self {
        Self {
            label: self.label,
            path: self.path.clone(),
            tree: self.tree,
            clock: self.clock,
            time: self.time,
            steps: self.steps.clone(),
            cancel: self.cancel.clone(),
            scope: self.scope.clone(),
            ..Self::new("", "", None)
        }
    }
}

impl Meter {
    fn new(label: &'static str, path: &str, budget: Option<(Axis, u64)>) -> Self {
        Self {
            label,
            path: path.to_string(),
            tree: None,
            clock: Clock::Wall(Instant::now()),
            time: match budget {
                Some((Axis::Millis, ms)) => Some(Duration::from_millis(ms)),
                _ => None,
            },
            steps: match budget {
                Some((Axis::Steps, limit)) => vec![(Arc::default(), limit)],
                _ => Vec::new(),
            },
            cancel: None,
            scope: None,
            ticks: AtomicU32::new(0),
            flushed: AtomicU32::new(0),
            stopped: AtomicBool::new(false),
            latch: Mutex::new(Latch::Running),
        }
    }

    pub fn none() -> Self {
        Self::new("", "", None)
    }

    pub fn steps(limit: u64) -> Self {
        Self::new("run", "", Some((Axis::Steps, limit)))
    }

    pub fn of(config: &Config) -> Self {
        Self::none().scope(config, "run", Some("total_ms"))
    }

    pub fn cancel(mut self, when: Arc<dyn Fn() -> bool + Send + Sync>) -> Self {
        self.cancel = Some(match self.cancel.take() {
            Some(prior) => Arc::new(move || when() || prior()),
            None => when,
        });
        self
    }

    pub fn steps_spent(&self) -> u64 {
        self.steps
            .first()
            .map_or(0, |(spent, _)| spent.load(Relaxed))
    }

    pub fn spend(&self, steps: u64) -> Result<(), Stop> {
        for (spent, _) in &self.steps {
            spent.fetch_add(steps, Relaxed);
        }
        let over = self
            .steps
            .iter()
            .find_map(|(spent, limit)| {
                let spent = spent.load(Relaxed);
                (spent > *limit).then_some((Axis::Steps, spent, *limit))
            })
            .or_else(|| {
                let time = self.time?;
                let spent = self.clock.over(time)?;
                Some((
                    Axis::Millis,
                    spent.as_millis() as u64,
                    time.as_millis() as u64,
                ))
            });
        let (axis, spent, limit) = match over {
            _ if self.cancel.as_ref().is_some_and(|cancelled| cancelled()) => (Axis::Cancel, 0, 0),
            Some(over) => over,
            None => return Ok(()),
        };
        Err(Stop {
            tree: self.tree,
            ..Stop::new(self.label, &self.path, axis, spent, limit)
        })
    }

    fn child(&self, label: &'static str, path: &str, budget: Option<(Axis, u64)>) -> Self {
        let mut child = Self::new(label, path, budget);
        if matches!(self.clock, Clock::Thread(..)) {
            child = child.on_thread_cpu();
        }
        if let Some(parent) = self.time {
            let left = parent.saturating_sub(self.clock.spent());
            child.time = Some(child.time.map_or(left, |time| time.min(left)));
        }
        child.steps.extend(self.steps.iter().cloned());
        child.cancel = self.cancel.clone();
        child
    }

    fn on_thread_cpu(mut self) -> Self {
        self.clock = Clock::Thread(Instant::now(), ThreadTime::now().as_duration());
        self
    }

    pub(crate) fn scope(&self, config: &Config, label: &'static str, key: Option<&str>) -> Self {
        self.child(label, "", budget(config, key))
    }

    pub(crate) fn tree(
        config: &Config,
        label: &'static str,
        key: Option<&str>,
        path: &str,
        tree: Option<u32>,
    ) -> Self {
        Self {
            tree,
            ..Self::new(label, path, budget(config, key)).on_thread_cpu()
        }
    }

    pub(crate) fn under(&self, scope: &Meter) -> Self {
        Self {
            scope: Some(Box::new(scope.clone())),
            ..self.clone()
        }
    }

    #[inline]
    pub(crate) fn tick(&self) -> bool {
        let ticks = self.ticks.load(Relaxed).wrapping_add(1);
        self.ticks.store(ticks, Relaxed);
        match ticks % CHECK_EVERY {
            0 => self.flush(),
            _ => !self.killed(),
        }
    }

    pub(crate) fn flush(&self) -> bool {
        let ticks = self.ticks.load(Relaxed);
        let steps = u64::from(ticks.wrapping_sub(self.flushed.swap(ticks, Relaxed)));
        let own = self.spend(steps);
        let checked = match &self.scope {
            Some(scope) => scope.spend(steps).and(own),
            None => own,
        };
        if !self.killed()
            && let Err(stop) = checked
        {
            self.latch(stop);
        }
        !self.killed()
    }

    /// Ends the run of this meter's tree with a stop raised inside it.
    pub(crate) fn kill(&self, stop: Stop) {
        self.latch(Stop {
            tree: stop.tree.or(self.tree),
            ..stop
        });
    }

    fn latch(&self, stop: Stop) {
        let mut latch = self.lock();
        if let Latch::Running = *latch {
            *latch = Latch::Stopped(stop);
            self.stopped.store(true, Relaxed);
        }
    }

    #[inline]
    pub(crate) fn killed(&self) -> bool {
        self.stopped.load(Relaxed)
    }

    pub(crate) fn take(&self) -> Option<Stop> {
        let mut latch = self.lock();
        match std::mem::replace(&mut *latch, Latch::Reported) {
            Latch::Stopped(stop) => Some(stop),
            Latch::Running => {
                *latch = Latch::Running;
                None
            }
            Latch::Reported => None,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Latch> {
        self.latch
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn each<I: IntoIterator>(
        &self,
        items: I,
    ) -> impl Iterator<Item = I::Item> + use<'_, I> {
        items.into_iter().take_while(move |_| self.tick())
    }
}

fn budget(config: &Config, key: Option<&str>) -> Option<(Axis, u64)> {
    key.and_then(|key| config.budgets.get(key).copied())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timed(label: &'static str, path: &str, ms: u64) -> Meter {
        Meter::new(label, path, Some((Axis::Millis, ms)))
    }

    #[test]
    fn a_stop_reports_the_values_it_saw() {
        let texts = [
            Stop::cut("depth", "a.py", 1_100, 1_024).to_string(),
            Stop::new("stack", "a.py", Axis::Bytes, 1_000, 2_000).to_string(),
            Stop::new("parse", "a.py", Axis::Fail, 0, 0).to_string(),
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
        let s = timed("walk", "a.py", 1);
        assert!(s.spend(0).is_ok());
        std::thread::sleep(Duration::from_millis(3));
        let k = s.spend(0).unwrap_err();
        assert_eq!((k.label.as_ref(), k.name.as_str()), ("walk", "a.py"));
    }

    #[test]
    fn none_never_trips() {
        assert!(Meter::none().spend(0).is_ok());
    }

    #[test]
    fn unbounded_child_of_unbounded_parent_never_trips_on_time() {
        let child = Meter::none().child("walk", "a.py", None);
        assert!(child.spend(0).is_ok());
    }

    #[test]
    fn unbounded_child_of_bounded_parent_still_trips() {
        let child = timed("run", "", 1).child("group", "", None);
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.spend(0).is_err());
    }

    #[test]
    fn bounded_child_of_unbounded_parent_still_trips() {
        let child = Meter::none().child("walk", "a.py", Some((Axis::Millis, 1)));
        std::thread::sleep(Duration::from_millis(3));
        assert!(child.spend(0).is_err());
    }

    #[test]
    fn a_step_budget_trips_after_its_steps_and_bounds_its_children() {
        let run = Meter::steps(10);
        let tree = run.child("walk", "a.py", Some((Axis::Millis, 60_000)));
        assert!(tree.spend(10).is_ok());
        let k = tree.spend(1).unwrap_err();
        assert_eq!(
            (k.label.as_ref(), k.axis, k.spent, k.limit),
            ("walk", Axis::Steps, 11, 10)
        );
        assert_eq!(
            k.to_string(),
            "a.py ran 11 steps in walk against a 10 steps budget"
        );
        assert!(run.spend(0).is_err());
    }

    #[test]
    fn cancellation_trips_an_unbounded_meter() {
        let s = Meter::none().cancel(Arc::new(|| true));
        assert_eq!(s.spend(0).unwrap_err().axis, Axis::Cancel);
    }
}
