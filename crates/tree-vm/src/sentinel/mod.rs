pub(crate) mod config;

use config::Budget;

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;

#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum Axis {
    Millis,
    Steps,
    Count,
    Bytes,
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Stop {
    #[rkyv(with = rkyv::with::AsOwned)]
    pub label: Cow<'static, str>,
    pub name: String,
    pub axis: Axis,
    pub spent: u64,
    pub limit: u64,
    /// False for a cut, which keeps what was built so far.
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
        let Self {
            label,
            name,
            axis,
            spent,
            limit,
            ..
        } = self;
        write!(f, "{label} stopped {name} at {spent} of {limit} ({axis:?})")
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

type Cancel = Arc<dyn Fn() -> bool + Send + Sync>;

/// A run-wide step cap, shared by every meter under the one that set it.
struct Steps {
    spent: AtomicU64,
    limit: u64,
}

/// The meter of one region a node runs in, under the meter of the region around it.
pub struct Meter {
    label: &'static str,
    path: String,
    tree: Option<u32>,
    clock: Clock,
    time: Option<Duration>,
    step_limit: Option<u64>,
    cancel: Option<Cancel>,
    parent: Option<Box<Meter>>,
    steps: Option<Arc<Steps>>,
    ticks: AtomicU32,
    flushed: AtomicU32,
    stopped: AtomicBool,
    latch: Mutex<Latch>,
}

impl Clone for Meter {
    fn clone(&self) -> Self {
        Self {
            path: self.path.clone(),
            cancel: self.cancel.clone(),
            parent: self.parent.clone(),
            steps: self.steps.clone(),
            step_limit: self.step_limit,
            ..Self::fresh(self.label, self.tree, self.clock, self.time)
        }
    }
}

impl Meter {
    fn fresh(label: &'static str, tree: Option<u32>, clock: Clock, time: Option<Duration>) -> Self {
        Self {
            label,
            path: String::new(),
            tree,
            clock,
            time,
            step_limit: None,
            cancel: None,
            parent: None,
            steps: None,
            ticks: AtomicU32::new(0),
            flushed: AtomicU32::new(0),
            stopped: AtomicBool::new(false),
            latch: Mutex::new(Latch::Running),
        }
    }

    pub fn none() -> Self {
        Self::fresh("", None, Clock::Wall(Instant::now()), None)
    }

    /// A run meter that stops after `limit` steps, so a gate's cut does not depend on the clock.
    pub fn steps(limit: u64) -> Self {
        Self {
            steps: Some(Arc::new(Steps {
                spent: AtomicU64::new(0),
                limit,
            })),
            ..Self::fresh("run", None, Clock::Wall(Instant::now()), None)
        }
    }

    pub fn steps_spent(&self) -> u64 {
        self.steps.as_ref().map_or(0, |s| s.spent.load(Relaxed))
    }

    /// Adds a run signal: once it holds, every meter under this one stops.
    pub fn cancel(mut self, when: Cancel) -> Self {
        self.cancel = Some(match self.cancel.take() {
            Some(prior) => Arc::new(move || when() || prior()),
            None => when,
        });
        self
    }

    /// A region's meter under this one; one with a path meters that input on its thread's CPU time.
    pub(crate) fn enter(
        &self,
        label: &'static str,
        budget: Option<Budget>,
        path: &str,
        tree: Option<u32>,
    ) -> Self {
        let clock = match path.is_empty() {
            true => Clock::Wall(Instant::now()),
            false => Clock::Thread(Instant::now(), ThreadTime::now().as_duration()),
        };
        Self {
            path: path.to_string(),
            parent: Some(Box::new(self.clone())),
            steps: self.steps.clone(),
            step_limit: budget.and_then(|b| b.steps),
            ..Self::fresh(
                label,
                tree,
                clock,
                budget.and_then(|b| b.ms).map(Duration::from_millis),
            )
        }
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.cancel.as_ref().is_some_and(|cancelled| cancelled())
            || self.parent.as_ref().is_some_and(|p| p.cancelled())
    }

    pub fn spend(&self) -> Result<(), Stop> {
        if self.cancelled() {
            return Err(Stop::new("cancelled", &self.path, Axis::Fail, 0, 0));
        }
        if let Some(steps) = &self.steps
            && steps.spent.load(Relaxed) > steps.limit
        {
            let spent = steps.spent.load(Relaxed);
            return Err(Stop::new(
                "run",
                &self.path,
                Axis::Steps,
                spent,
                steps.limit,
            ));
        }
        self.over()
    }

    /// The outermost region whose time ran out, so a scope's stop wins over its tree's.
    fn over(&self) -> Result<(), Stop> {
        self.parent.as_ref().map_or(Ok(()), |p| p.over())?;
        let Some(spent) = self.time.and_then(|time| self.clock.over(time)) else {
            return Ok(());
        };
        let limit = self.time.map_or(0, |t| t.as_millis() as u64);
        Err(Stop {
            tree: self.tree,
            ..Stop::new(
                self.label,
                &self.path,
                Axis::Millis,
                spent.as_millis() as u64,
                limit,
            )
        })
    }

    #[inline]
    pub(crate) fn tick(&self) -> bool {
        let ticks = self.ticks.load(Relaxed).wrapping_add(1);
        self.ticks.store(ticks, Relaxed);
        if let Some(limit) = self.step_limit
            && u64::from(ticks) > limit
        {
            self.kill(Stop::new(
                self.label,
                &self.path,
                Axis::Steps,
                u64::from(ticks),
                limit,
            ));
            return false;
        }
        match ticks % CHECK_EVERY {
            0 => self.flush(),
            _ => !self.killed(),
        }
    }

    pub(crate) fn flush(&self) -> bool {
        if let Some(steps) = &self.steps {
            let ticks = self.ticks.load(Relaxed);
            let delta = ticks.wrapping_sub(self.flushed.swap(ticks, Relaxed));
            steps.spent.fetch_add(u64::from(delta), Relaxed);
        }
        if !self.killed()
            && let Err(stop) = self.spend()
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

#[cfg(test)]
mod tests {
    use super::*;

    fn sleep(ms: u64) {
        std::thread::sleep(Duration::from_millis(ms));
    }

    #[test]
    fn a_scope_trips_after_its_budget() {
        let s = Meter::none().enter(
            "walk",
            Some(Budget {
                ms: Some(1),
                steps: None,
            }),
            "",
            None,
        );
        assert!(s.spend().is_ok());
        sleep(3);
        assert_eq!(s.spend().unwrap_err().label, "walk");
    }

    #[test]
    fn none_never_trips() {
        assert!(Meter::none().enter("walk", None, "", None).spend().is_ok());
    }

    #[test]
    fn a_tree_under_a_spent_scope_stops_with_the_scope() {
        let scope = Meter::none().enter(
            "run",
            Some(Budget {
                ms: Some(1),
                steps: None,
            }),
            "",
            None,
        );
        let tree = scope.enter("walk", None, "a.py", Some(3));
        sleep(3);
        let stop = tree.spend().unwrap_err();
        assert_eq!((stop.label.as_ref(), stop.tree), ("run", None));
    }

    #[test]
    fn a_tree_kill_carries_its_slot() {
        let tree = Meter::none().enter("walk", None, "a.py", Some(3));
        tree.kill(Stop::new("edges", "a.py", Axis::Count, 2, 1));
        assert_eq!(tree.take().unwrap().tree, Some(3));
    }

    #[test]
    fn a_step_cap_bounds_the_regions_under_it() {
        let run = Meter::steps(10);
        let tree = run.enter("walk", None, "a.py", Some(0));
        (0..CHECK_EVERY).for_each(|_| _ = tree.tick());
        assert_eq!(run.steps_spent(), u64::from(CHECK_EVERY));
        assert_eq!(tree.spend().unwrap_err().axis, Axis::Steps);
    }

    #[test]
    fn cancellation_reaches_every_region_under_it() {
        let run = Meter::none().cancel(Arc::new(|| true));
        let tree = run.enter("walk", None, "a.py", None);
        assert_eq!(tree.spend().unwrap_err().label, "cancelled");
    }
}
