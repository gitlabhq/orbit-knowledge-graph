#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::io;
use std::marker::PhantomData;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use indexing_engine_next::prelude::*;
use indexing_engine_next::{Engine, LaneConfig};
use opentelemetry::metrics::{Meter, MeterProvider};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

pub const SECOND: Duration = Duration::from_secs(1);
pub const MINUTE: Duration = Duration::from_secs(60);
pub const HOUR: Duration = Duration::from_secs(60 * 60);

pub const BIG: Lane = Lane::new("big");

pub type TestWorker = ScriptedWorker<Shared>;
pub type ExclusiveWorker = ScriptedWorker<Exclusive>;

pub type TestPlanner = TaskPlanner<TestWorker>;
pub type ExclusivePlanner = TaskPlanner<ExclusiveWorker>;

pub enum Run {
    Done,
    DoneWithRows(&'static str, u64),
    NoChange,
    Spawn(Vec<u64>),
    Error(TaskError),
    Sleep(Duration),
    HoldPool(&'static str, Duration),
    DetachThenSleep(Duration),
}

pub struct ScriptedWorker<A> {
    runs: Mutex<HashMap<u64, VecDeque<Run>>>,
    access: PhantomData<fn() -> A>,
}

pub trait ScriptedAccess: Access {
    const WORKER_NAME: &'static str;
}

pub struct TaskPlanner<W> {
    keys: Vec<u64>,
    lanes: HashMap<u64, Lane>,
    page_size: usize,
    worker: PhantomData<fn() -> W>,
}

pub struct DownstreamWorker;

#[derive(Default)]
pub struct DownstreamPlanner {
    lane: Option<Lane>,
}

pub struct ReplanReconciler {
    keys: Vec<u64>,
}

pub fn big_lane() -> LaneConfig {
    LaneConfig::new(NonZeroU32::MIN, 15 * MINUTE)
}

pub fn nonzero(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).unwrap()
}

pub fn tenant() -> Tenant {
    Tenant::new("tenant-1")
}

pub fn task_key(task: u64) -> Key {
    Key::new("task", task)
}

pub fn events(tasks: impl IntoIterator<Item = u64>) -> Fired {
    let tasks: Vec<u64> = tasks.into_iter().collect();
    Fired::Events(EventBatch::encode("tasks.changed", &tasks).unwrap())
}

pub fn manual(tasks: impl IntoIterator<Item = u64>) -> Fired {
    Fired::Manual {
        tenant: tenant(),
        keys: tasks.into_iter().map(task_key).collect(),
    }
}

pub fn sweep() -> Fired {
    Fired::Sweep {
        cursor: None,
        tag: "rebuild".to_owned(),
    }
}

impl ScriptedAccess for Shared {
    const WORKER_NAME: &'static str = "test.worker";
}

impl ScriptedAccess for Exclusive {
    const WORKER_NAME: &'static str = "exclusive.worker";
}

impl<A> Default for ScriptedWorker<A> {
    fn default() -> Self {
        Self {
            runs: Mutex::default(),
            access: PhantomData,
        }
    }
}

impl<A> ScriptedWorker<A> {
    pub fn runs(self, task: u64, runs: impl IntoIterator<Item = Run>) -> Self {
        self.runs.lock().entry(task).or_default().extend(runs);
        self
    }

    fn take_next_run(&self, task: u64) -> Run {
        self.runs
            .lock()
            .get_mut(&task)
            .and_then(VecDeque::pop_front)
            .unwrap_or(Run::Done)
    }
}

impl<W> Default for TaskPlanner<W> {
    fn default() -> Self {
        Self {
            keys: Vec::new(),
            lanes: HashMap::new(),
            page_size: usize::MAX,
            worker: PhantomData,
        }
    }
}

impl<W> TaskPlanner<W> {
    pub fn with_keys(mut self, tasks: impl IntoIterator<Item = u64>) -> Self {
        self.keys.extend(tasks);
        self
    }

    pub fn with_lane(mut self, task: u64, lane: Lane) -> Self {
        self.lanes.insert(task, lane);
        self
    }

    pub fn with_page_size(mut self, page_size: usize) -> Self {
        self.page_size = page_size;
        self
    }

    fn read_page(&self, cursor: Option<String>) -> Result<(Vec<u64>, Option<String>), PlanError> {
        let start: usize = cursor.as_deref().unwrap_or("0").parse()?;
        let end = start.saturating_add(self.page_size).min(self.keys.len());
        let next_page = (end < self.keys.len()).then(|| end.to_string());
        Ok((self.keys[start..end].to_vec(), next_page))
    }
}

impl DownstreamPlanner {
    pub fn in_lane(lane: Lane) -> Self {
        Self { lane: Some(lane) }
    }
}

impl ReplanReconciler {
    pub fn for_keys(tasks: impl IntoIterator<Item = u64>) -> Self {
        Self {
            keys: tasks.into_iter().collect(),
        }
    }
}

#[async_trait]
impl<A: ScriptedAccess> Worker for ScriptedWorker<A> {
    const NAME: &'static str = A::WORKER_NAME;
    type Access = A;
    type Input = u64;
    type Output = u64;

    fn key(task: &u64) -> Key {
        task_key(*task)
    }

    async fn run(&self, ctx: &TaskContext<A>, task: u64) -> Result<Outcome<u64>, TaskError> {
        match self.take_next_run(task) {
            Run::Done => Ok(Outcome::done(task)),
            Run::DoneWithRows(label, count) => Ok(Outcome::done(task).rows(label, count)),
            Run::NoChange => Ok(Outcome::no_change()),
            Run::Spawn(children) => Ok(Outcome::done(task).spawn::<Self>(children)),
            Run::Error(error) => Err(error),
            Run::Sleep(duration) => {
                tokio::time::sleep(duration).await;
                Ok(Outcome::done(task))
            }
            Run::DetachThenSleep(duration) => {
                ctx.detach();
                tokio::time::sleep(duration).await;
                Ok(Outcome::done(task))
            }
            Run::HoldPool(pool, duration) => {
                let _permit = ctx.pool(pool).await?;
                tokio::time::sleep(duration).await;
                Ok(Outcome::done(task))
            }
        }
    }
}

#[async_trait]
impl<W: Worker<Input = u64>> Planner for TaskPlanner<W> {
    const NAME: &'static str = "test.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["tasks.changed"],
            batch: 500,
            linger: Duration::from_secs(2),
        }]
    }

    async fn plan(&self, ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        let tasks: Vec<u64> = match fired {
            Fired::Events(batch) => batch.decode()?,
            Fired::Manual { keys, .. } => self
                .keys
                .iter()
                .copied()
                .filter(|task| keys.contains(&W::key(task)))
                .collect(),
            Fired::Sweep { cursor, .. } => {
                let (page, next_page) = self.read_page(cursor)?;
                ctx.continue_from(next_page);
                page
            }
            Fired::Timer(_) => return Ok(()),
        };
        for task in tasks {
            let submit = ctx.submit::<W>(tenant(), task);
            if let Some(lane) = self.lanes.get(&task) {
                submit.lane(lane.clone());
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Worker for DownstreamWorker {
    const NAME: &'static str = "downstream.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(task: &u64) -> Key {
        task_key(*task)
    }

    async fn run(&self, _: &TaskContext<Shared>, _: u64) -> Result<Outcome<()>, TaskError> {
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Planner for DownstreamPlanner {
    const NAME: &'static str = "downstream.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::done::<TestWorker>()]
    }

    async fn plan(&self, ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        match fired {
            Fired::Events(batch) => {
                for task in batch.outputs::<TestWorker>()? {
                    let submit = ctx.submit::<DownstreamWorker>(tenant(), task);
                    if let Some(lane) = &self.lane {
                        submit.lane(lane.clone());
                    }
                }
            }
            Fired::Manual { .. } | Fired::Sweep { .. } | Fired::Timer(_) => {}
        }
        Ok(())
    }
}

#[async_trait]
impl Reconciler for ReplanReconciler {
    const NAME: &'static str = "replan.reconciler";
    const WRITES: &'static [&'static str] = &[];
    const EVERY: Duration = Duration::from_secs(60);

    async fn reconcile(&self, ctx: &ReconcileContext) -> Result<(), ReconcileError> {
        for task in &self.keys {
            let key = task_key(*task);
            if ctx.last_job::<TestWorker>(&tenant(), &key).await?.is_none() {
                ctx.replan::<TestPlanner>(&tenant(), vec![key]).await?;
            }
        }
        Ok(())
    }
}

pub struct RunningEngine {
    stop: Arc<Notify>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl RunningEngine {
    pub fn start(engine: Engine) -> Self {
        let stop = Arc::new(Notify::new());
        let task = tokio::spawn({
            let stop = Arc::clone(&stop);
            async move { engine.serve(stop.notified()).await }
        });
        Self { stop, task }
    }

    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    pub fn request_stop(&self) {
        self.stop.notify_one();
    }

    pub async fn finish(self) -> anyhow::Result<()> {
        self.task.await.expect("serve joins cleanly")
    }

    pub async fn stop(self) -> anyhow::Result<()> {
        self.stop.notify_one();
        self.finish().await
    }

    pub async fn stop_within(self, timeout: Duration) -> anyhow::Result<()> {
        self.stop.notify_one();
        tokio::time::timeout(timeout, self.task)
            .await
            .expect("serve stops within timeout")
            .expect("serve joins cleanly")
    }

    pub fn abort(self) {
        self.stop.notify_one();
        self.task.abort();
    }
}

pub struct MetricHarness {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
    pub meter: Meter,
}

impl MetricHarness {
    pub fn new() -> Self {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        let meter = provider.meter("test");
        Self {
            provider,
            exporter,
            meter,
        }
    }

    pub fn flush(&self) {
        self.exporter.reset();
        self.provider
            .force_flush()
            .expect("the meter provider flushes");
    }

    fn visit_metric(&self, name: &str, mut visit: impl FnMut(&AggregatedMetrics)) {
        for resource in self.exporter.get_finished_metrics().unwrap() {
            for scope in resource.scope_metrics() {
                for m in scope.metrics().filter(|m| m.name() == name) {
                    visit(m.data());
                }
            }
        }
    }

    pub fn counter(&self, name: &str, expected: &[(&str, &str)]) -> u64 {
        let mut total = 0;
        self.visit_metric(name, |data| {
            if let AggregatedMetrics::U64(MetricData::Sum(sum)) = data {
                for point in sum.data_points() {
                    if attrs_match(point.attributes(), expected) {
                        total += point.value();
                    }
                }
            }
        });
        total
    }

    pub fn up_down(&self, name: &str, expected: &[(&str, &str)]) -> i64 {
        let mut total = 0;
        self.visit_metric(name, |data| {
            if let AggregatedMetrics::I64(MetricData::Sum(sum)) = data {
                for point in sum.data_points() {
                    if attrs_match(point.attributes(), expected) {
                        total += point.value();
                    }
                }
            }
        });
        total
    }

    pub fn histogram(&self, name: &str, expected: &[(&str, &str)]) -> (u64, f64) {
        let mut count = 0;
        let mut sum = 0.0;
        self.visit_metric(name, |data| {
            if let AggregatedMetrics::F64(MetricData::Histogram(hist)) = data {
                for point in hist.data_points() {
                    if attrs_match(point.attributes(), expected) {
                        count += point.count();
                        sum += point.sum();
                    }
                }
            }
        });
        (count, sum)
    }
}

fn attrs_match<'a>(
    mut attrs: impl Iterator<Item = &'a opentelemetry::KeyValue>,
    expected: &[(&str, &str)],
) -> bool {
    let pairs: Vec<(&str, String)> = attrs
        .by_ref()
        .map(|kv| (kv.key.as_str(), kv.value.as_str().into_owned()))
        .collect();
    expected.iter().all(|(key, value)| {
        pairs
            .iter()
            .any(|(actual_key, actual_val)| actual_key == key && actual_val == value)
    })
}

#[derive(Clone, Default)]
pub struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogCapture {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl LogCapture {
    pub fn install(&self) -> tracing::subscriber::DefaultGuard {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().clone()).unwrap()
    }
}

pub async fn wait_until(
    attempts: usize,
    interval: Duration,
    mut ready: impl FnMut() -> bool,
) -> bool {
    for _ in 0..attempts {
        if ready() {
            return true;
        }
        tokio::time::sleep(interval).await;
    }
    ready()
}
