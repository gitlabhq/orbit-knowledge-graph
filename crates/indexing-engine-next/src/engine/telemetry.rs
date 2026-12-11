use std::sync::Arc;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter, UpDownCounter};
use orbit_observability::indexer::engine_next::{self as engine, labels};
#[cfg(any(test, feature = "testkit"))]
use parking_lot::Mutex;
#[cfg(any(test, feature = "testkit"))]
use tokio::sync::Notify;

#[cfg(any(test, feature = "testkit"))]
use crate::api::config::format_duration;
use crate::api::lane::{Lane, LaneId};
use crate::api::{Failure, JobId, TaskId};
use crate::ports::queue::TaskMessage;
use crate::protocol::retry::NextStep;

const POOL_WAIT_LOG_THRESHOLD: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TriggerKind {
    Timer,
    Stream,
    Done,
    Manual,
    Sweep,
}

impl TriggerKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Timer => "timer",
            Self::Stream => "stream",
            Self::Done => "done",
            Self::Manual => "manual",
            Self::Sweep => "sweep",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReconcileFailure {
    ClaimFailed,
    Failed,
}

impl ReconcileFailure {
    fn as_outcome(self) -> &'static str {
        match self {
            Self::ClaimFailed => "claim_failed",
            Self::Failed => "failed",
        }
    }

    #[cfg(any(test, feature = "testkit"))]
    fn timeline_prefix(self) -> &'static str {
        match self {
            Self::ClaimFailed => "claim failed",
            Self::Failed => "reconcile failed",
        }
    }
}

#[cfg(any(test, feature = "testkit"))]
pub(crate) struct Timeline {
    state: Mutex<TimelineState>,
    elapsed: Arc<dyn Fn() -> Duration + Send + Sync>,
    pub(crate) changed: Notify,
}

#[cfg(any(test, feature = "testkit"))]
#[derive(Default)]
struct TimelineState {
    lines: Vec<String>,
    open_runs: usize,
}

#[cfg(any(test, feature = "testkit"))]
impl Timeline {
    pub(crate) fn new(elapsed: Arc<dyn Fn() -> Duration + Send + Sync>) -> Self {
        Self {
            state: Mutex::default(),
            elapsed,
            changed: Notify::new(),
        }
    }

    pub(crate) fn list_lines(&self) -> Vec<String> {
        self.state.lock().lines.clone()
    }

    pub(crate) fn has_open_runs(&self) -> bool {
        self.state.lock().open_runs > 0
    }

    fn open_run(&self) {
        self.state.lock().open_runs += 1;
        self.changed.notify_waiters();
    }

    fn close_run(&self) {
        let mut state = self.state.lock();
        state.open_runs = state.open_runs.saturating_sub(1);
        drop(state);
        self.changed.notify_waiters();
    }

    fn push_line(&self, subject: &str, text: &str) {
        let elapsed = format_duration((self.elapsed)());
        self.state
            .lock()
            .lines
            .push(format!("{elapsed} {subject} {text}"));
        self.changed.notify_waiters();
    }

    fn push_task_line(&self, message: &TaskMessage, text: &str) {
        let lane = LaneId::new(message.worker.clone(), message.lane.clone());
        let subject = format!("{lane} {}", message.key);
        self.push_line(&subject, text);
    }
}

#[derive(Clone)]
pub(crate) struct Telemetry {
    instruments: Arc<Instruments>,
    #[cfg(any(test, feature = "testkit"))]
    timeline: Option<Arc<Timeline>>,
}

struct Instruments {
    tasks_submitted: Counter<u64>,
    tasks_finished: Counter<u64>,
    task_duration: Histogram<f64>,
    task_wait_duration: Histogram<f64>,
    task_rows: Counter<u64>,
    task_failures: Counter<u64>,
    task_errors: Counter<u64>,
    active_slots: UpDownCounter<i64>,
    lane_pull_errors: Counter<u64>,
    lane_panics: Counter<u64>,
    pool_wait_duration: Histogram<f64>,
    active_pool_permits: UpDownCounter<i64>,
    pool_permit_losses: Counter<u64>,
    trigger_runs: Counter<u64>,
    trigger_errors: Counter<u64>,
    trigger_duration: Histogram<f64>,
    trigger_tasks_submitted: Counter<u64>,
    trigger_events_dropped: Counter<u64>,
    reconcile_runs: Counter<u64>,
    reconcile_duration: Histogram<f64>,
}

impl Default for Telemetry {
    fn default() -> Self {
        let meter = orbit_observability::meter();
        Self::with_meter(&meter)
    }
}

impl Telemetry {
    pub(crate) fn with_meter(meter: &Meter) -> Self {
        Self {
            instruments: Arc::new(Instruments {
                tasks_submitted: engine::TASKS_SUBMITTED.build_counter_u64(meter),
                tasks_finished: engine::TASKS_FINISHED.build_counter_u64(meter),
                task_duration: engine::TASK_DURATION.build_histogram_f64(meter),
                task_wait_duration: engine::TASK_WAIT_DURATION.build_histogram_f64(meter),
                task_rows: engine::TASK_ROWS.build_counter_u64(meter),
                task_failures: engine::TASK_FAILURES.build_counter_u64(meter),
                task_errors: engine::TASK_ERRORS.build_counter_u64(meter),
                active_slots: engine::ACTIVE_SLOTS.build_up_down_counter_i64(meter),
                lane_pull_errors: engine::LANE_PULL_ERRORS.build_counter_u64(meter),
                lane_panics: engine::LANE_PANICS.build_counter_u64(meter),
                pool_wait_duration: engine::POOL_WAIT_DURATION.build_histogram_f64(meter),
                active_pool_permits: engine::ACTIVE_POOL_PERMITS.build_up_down_counter_i64(meter),
                pool_permit_losses: engine::POOL_PERMIT_LOSSES.build_counter_u64(meter),
                trigger_runs: engine::TRIGGER_RUNS.build_counter_u64(meter),
                trigger_errors: engine::TRIGGER_ERRORS.build_counter_u64(meter),
                trigger_duration: engine::TRIGGER_DURATION.build_histogram_f64(meter),
                trigger_tasks_submitted: engine::TRIGGER_TASKS_SUBMITTED.build_counter_u64(meter),
                trigger_events_dropped: engine::TRIGGER_EVENTS_DROPPED.build_counter_u64(meter),
                reconcile_runs: engine::RECONCILE_RUNS.build_counter_u64(meter),
                reconcile_duration: engine::RECONCILE_DURATION.build_histogram_f64(meter),
            }),
            #[cfg(any(test, feature = "testkit"))]
            timeline: None,
        }
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn with_timeline(mut self, timeline: Option<Arc<Timeline>>) -> Self {
        self.timeline = timeline;
        self
    }

    pub(crate) fn record_task_submitted(&self, message: &TaskMessage, already_pending: bool) {
        log_task_step(message, "submitted");
        let outcome = if already_pending {
            "already_pending"
        } else {
            "added"
        };
        let (worker, lane) = task_labels(message);
        self.instruments
            .tasks_submitted
            .add(1, &[worker, lane, KeyValue::new(labels::OUTCOME, outcome)]);
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            let text = if already_pending {
                "already pending"
            } else {
                "submitted"
            };
            timeline.push_task_line(message, text);
        }
    }

    pub(crate) fn record_task_published(
        &self,
        task: TaskId,
        job: JobId,
        worker: &str,
        lane: &Lane,
    ) {
        log_task_step_fields(task, job, worker, lane.as_str(), "published");
    }

    pub(crate) fn record_task_delivered(&self, message: &TaskMessage) {
        log_task_step(message, "delivered");
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            timeline.open_run();
        }
    }

    pub(crate) fn record_task_step(&self, message: &TaskMessage, step: &'static str) {
        log_task_step(message, step);
    }

    pub(crate) fn record_task_given_back(&self, message: &TaskMessage) {
        log_task_step(message, "given_back");
        self.increment_task_error(message, "given_back", "lease_held");
        self.close_run();
    }

    pub(crate) fn record_task_started(
        &self,
        message: &TaskMessage,
        waited: Duration,
        attempt: u16,
    ) {
        let task_id = message.task.as_uuid().to_string();
        let job_id = message.job.as_uuid().to_string();
        orbit_log_fields::debug!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = message.worker.as_str(),
            safe(LANE) = message.lane.as_str(),
            safe(PHASE) = "started",
            safe(ATTEMPT) = attempt,
            safe(WAIT_DURATION_S) = waited.as_secs_f64(),
            "a task started after it waited since its submit"
        );
        let (worker, lane) = task_labels(message);
        self.instruments
            .task_wait_duration
            .record(waited.as_secs_f64(), &[worker, lane]);
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            timeline.push_task_line(message, &format!("started attempt {attempt}"));
        }
    }

    pub(crate) fn record_task_finished(
        &self,
        message: &TaskMessage,
        changed: bool,
        duration: Duration,
        rows: u64,
    ) {
        let task_id = message.task.as_uuid().to_string();
        let job_id = message.job.as_uuid().to_string();
        let outcome = if changed { "done" } else { "no_change" };
        orbit_log_fields::debug!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = message.worker.as_str(),
            safe(LANE) = message.lane.as_str(),
            safe(PHASE) = "finished",
            safe(OUTCOME) = outcome,
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(ROW_COUNT) = rows,
            "a task of the engine completed"
        );
        let (worker, lane) = task_labels(message);
        let attrs = [
            worker.clone(),
            lane.clone(),
            KeyValue::new(labels::OUTCOME, outcome),
        ];
        self.instruments.tasks_finished.add(1, &attrs);
        self.instruments
            .task_duration
            .record(duration.as_secs_f64(), &attrs);
        if rows > 0 {
            self.instruments.task_rows.add(rows, &[worker, lane]);
        }
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            let text = if changed { "done" } else { "no change" };
            timeline.push_task_line(message, text);
            timeline.close_run();
        }
    }

    pub(crate) fn record_task_failed(
        &self,
        message: &TaskMessage,
        failure: &Failure,
        next: &NextStep,
        duration: Duration,
    ) {
        log_task_failure(message, failure, next, duration);
        let (worker, lane) = task_labels(message);
        self.instruments.task_failures.add(
            1,
            &[
                worker.clone(),
                lane.clone(),
                KeyValue::new(labels::ERROR_KIND, failure.kind),
                KeyValue::new(labels::NEXT_STEP, next.kind()),
            ],
        );
        self.instruments.task_duration.record(
            duration.as_secs_f64(),
            &[worker, lane, KeyValue::new(labels::OUTCOME, "failed")],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            let text = format!("{}, {}", failure.kind.replace('_', " "), next.describe());
            timeline.push_task_line(message, &text);
            timeline.close_run();
        }
    }

    pub(crate) fn record_task_renewal_lost(&self, message: &TaskMessage) {
        let task_id = message.task.as_uuid().to_string();
        let job_id = message.job.as_uuid().to_string();
        orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = message.worker.as_str(),
            safe(LANE) = message.lane.as_str(),
            safe(PHASE) = "renewal_lost",
            "a task lost its lease while running"
        );
        self.increment_task_error(message, "renewal_lost", "lease_lost");
        self.close_run();
    }

    pub(crate) fn record_task_error(
        &self,
        message: &TaskMessage,
        step: &'static str,
        failure: &Failure,
        ends_run: bool,
    ) {
        let task_id = message.task.as_uuid().to_string();
        let job_id = message.job.as_uuid().to_string();
        orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = message.worker.as_str(),
            safe(LANE) = message.lane.as_str(),
            safe(PHASE) = step,
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task step of the engine failed"
        );
        self.increment_task_error(message, step, failure.kind);
        if ends_run {
            self.close_run();
        }
    }

    pub(crate) fn record_lane_pull_failed(&self, lane: &LaneId, failure: &Failure) {
        orbit_log_fields::warn!(
            safe(TASK) = lane.worker(),
            safe(LANE) = lane.lane().as_str(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "the pull of a lane failed"
        );
        self.instruments.lane_pull_errors.add(
            1,
            &[
                KeyValue::new(labels::WORKER, lane.worker().to_owned()),
                KeyValue::new(labels::LANE, lane.lane().as_str().to_owned()),
                KeyValue::new(labels::ERROR_KIND, failure.kind),
            ],
        );
    }

    pub(crate) fn record_lane_panicked(&self, lane: &LaneId, failure: &Failure) {
        orbit_log_fields::error!(
            safe(TASK) = lane.worker(),
            safe(LANE) = lane.lane().as_str(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a lane loop panicked and will restart"
        );
        self.instruments.lane_panics.add(
            1,
            &[
                KeyValue::new(labels::WORKER, lane.worker().to_owned()),
                KeyValue::new(labels::LANE, lane.lane().as_str().to_owned()),
            ],
        );
    }

    pub(crate) fn record_slot_delta(&self, lane: &LaneId, delta: i64) {
        self.instruments.active_slots.add(
            delta,
            &[
                KeyValue::new(labels::WORKER, lane.worker().to_owned()),
                KeyValue::new(labels::LANE, lane.lane().as_str().to_owned()),
            ],
        );
    }

    pub(crate) fn record_pool_acquired(&self, pool: &str, waited: Duration) {
        if waited >= POOL_WAIT_LOG_THRESHOLD {
            orbit_log_fields::debug!(
                safe(POOL) = pool,
                safe(WAIT_DURATION_S) = waited.as_secs_f64(),
                "a task waited for a pool permit"
            );
        }
        let label = KeyValue::new(labels::POOL, pool.to_owned());
        self.instruments.pool_wait_duration.record(
            waited.as_secs_f64(),
            &[label.clone(), KeyValue::new(labels::OUTCOME, "acquired")],
        );
        self.instruments.active_pool_permits.add(1, &[label]);
    }

    pub(crate) fn record_pool_timed_out(&self, pool: &str, waited: Duration) {
        orbit_log_fields::warn!(
            safe(POOL) = pool,
            safe(WAIT_DURATION_S) = waited.as_secs_f64(),
            "a task timed out waiting for a pool permit"
        );
        self.instruments.pool_wait_duration.record(
            waited.as_secs_f64(),
            &[
                KeyValue::new(labels::POOL, pool.to_owned()),
                KeyValue::new(labels::OUTCOME, "timed_out"),
            ],
        );
    }

    pub(crate) fn record_pool_lost(&self, pool: &str) {
        orbit_log_fields::warn!(safe(POOL) = pool, "a shared pool permit lost its lease");
        self.instruments
            .pool_permit_losses
            .add(1, &[KeyValue::new(labels::POOL, pool.to_owned())]);
    }

    pub(crate) fn record_pool_released(&self, pool: &str) {
        self.instruments
            .active_pool_permits
            .add(-1, &[KeyValue::new(labels::POOL, pool.to_owned())]);
    }

    pub(crate) fn record_trigger_planned(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        duration: Duration,
        tasks: usize,
        events: usize,
    ) {
        orbit_log_fields::debug!(
            safe(TASK) = planner,
            safe(TRIGGER) = kind.as_str(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(COUNT) = tasks,
            safe(BATCH_SIZE) = events,
            "a planner of the engine ran"
        );
        let planner_kv = KeyValue::new(labels::PLANNER, planner);
        let trigger_kv = KeyValue::new(labels::TRIGGER, kind.as_str());
        self.instruments.trigger_runs.add(
            1,
            &[
                planner_kv.clone(),
                trigger_kv.clone(),
                KeyValue::new(labels::OUTCOME, "ok"),
            ],
        );
        self.instruments.trigger_duration.record(
            duration.as_secs_f64(),
            &[planner_kv.clone(), trigger_kv.clone()],
        );
        if tasks > 0 {
            let count = u64::try_from(tasks).unwrap_or(u64::MAX);
            self.instruments
                .trigger_tasks_submitted
                .add(count, &[planner_kv, trigger_kv]);
        }
    }

    pub(crate) fn record_trigger_plan_failed(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        failure: &Failure,
        retry_after: Option<Duration>,
    ) {
        if let Some(delay) = retry_after {
            orbit_log_fields::warn!(
                safe(TASK) = planner,
                safe(TRIGGER) = kind.as_str(),
                safe(PHASE) = "plan_failed",
                safe(RETRY_DELAY_S) = delay.as_secs_f64(),
                safe(ERROR_TYPE) = failure.kind,
                expanded(ERROR_MESSAGE) = failure.message.as_str(),
                "a trigger of the engine failed"
            );
            #[cfg(any(test, feature = "testkit"))]
            if let Some(timeline) = &self.timeline {
                let text = format!(
                    "plan failed, retry in {}: {}",
                    format_duration(delay),
                    failure.message
                );
                timeline.push_line(planner, &text);
            }
        } else {
            log_trigger_step_failure(planner, kind, "plan_failed", failure);
        }
        self.instruments.trigger_runs.add(
            1,
            &[
                KeyValue::new(labels::PLANNER, planner),
                KeyValue::new(labels::TRIGGER, kind.as_str()),
                KeyValue::new(labels::OUTCOME, "failed"),
            ],
        );
    }

    pub(crate) fn record_trigger_dropped(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        events: usize,
        failure: &Failure,
    ) {
        orbit_log_fields::warn!(
            safe(TASK) = planner,
            safe(TRIGGER) = kind.as_str(),
            safe(PHASE) = "dropped",
            safe(COUNT) = events,
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a trigger of the engine dropped events"
        );
        let count = u64::try_from(events).unwrap_or(u64::MAX);
        self.instruments.trigger_events_dropped.add(
            count,
            &[
                KeyValue::new(labels::PLANNER, planner),
                KeyValue::new(labels::TRIGGER, kind.as_str()),
            ],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            let noun = if events == 1 { "event" } else { "events" };
            let text = format!("plan failed, dropped {events} {noun}: {}", failure.message);
            timeline.push_line(planner, &text);
        }
    }

    pub(crate) fn record_trigger_error(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        step: &'static str,
        failure: &Failure,
    ) {
        log_trigger_step_failure(planner, kind, step, failure);
        self.instruments.trigger_errors.add(
            1,
            &[
                KeyValue::new(labels::PLANNER, planner),
                KeyValue::new(labels::TRIGGER, kind.as_str()),
                KeyValue::new(labels::STEP, step),
                KeyValue::new(labels::ERROR_KIND, failure.kind),
            ],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            let label = step.replace('_', " ");
            timeline.push_line(planner, &format!("{label}: {}", failure.message));
        }
    }

    pub(crate) fn record_reconcile_completed(&self, reconciler: &'static str, duration: Duration) {
        orbit_log_fields::debug!(
            safe(TASK) = reconciler,
            safe(DURATION_S) = duration.as_secs_f64(),
            "a reconcile tick of the engine completed"
        );
        let label = KeyValue::new(labels::RECONCILER, reconciler);
        self.instruments
            .reconcile_runs
            .add(1, &[label.clone(), KeyValue::new(labels::OUTCOME, "ok")]);
        self.instruments
            .reconcile_duration
            .record(duration.as_secs_f64(), &[label]);
    }

    pub(crate) fn record_reconcile_failed(
        &self,
        reconciler: &'static str,
        kind: ReconcileFailure,
        failure: &Failure,
    ) {
        orbit_log_fields::warn!(
            safe(TASK) = reconciler,
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a reconcile tick of the engine failed"
        );
        self.instruments.reconcile_runs.add(
            1,
            &[
                KeyValue::new(labels::RECONCILER, reconciler),
                KeyValue::new(labels::OUTCOME, kind.as_outcome()),
            ],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            let prefix = kind.timeline_prefix();
            timeline.push_line(reconciler, &format!("{prefix}: {}", failure.message));
        }
    }

    pub(crate) fn record_reconcile_timed_out(&self, reconciler: &'static str, limit: Duration) {
        orbit_log_fields::warn!(
            safe(TASK) = reconciler,
            safe(DURATION_S) = limit.as_secs_f64(),
            "a reconcile tick of the engine ran past its limit"
        );
        let label = KeyValue::new(labels::RECONCILER, reconciler);
        self.instruments.reconcile_runs.add(
            1,
            &[label.clone(), KeyValue::new(labels::OUTCOME, "timed_out")],
        );
        self.instruments
            .reconcile_duration
            .record(limit.as_secs_f64(), &[label]);
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            let text = format!("reconcile timed out after {}", format_duration(limit));
            timeline.push_line(reconciler, &text);
        }
    }

    fn increment_task_error(
        &self,
        message: &TaskMessage,
        step: &'static str,
        error_kind: &'static str,
    ) {
        let (worker, lane) = task_labels(message);
        self.instruments.task_errors.add(
            1,
            &[
                worker,
                lane,
                KeyValue::new(labels::STEP, step),
                KeyValue::new(labels::ERROR_KIND, error_kind),
            ],
        );
    }

    fn close_run(&self) {
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.timeline {
            timeline.close_run();
        }
    }
}

fn task_labels(message: &TaskMessage) -> (KeyValue, KeyValue) {
    (
        KeyValue::new(labels::WORKER, message.worker.clone()),
        KeyValue::new(labels::LANE, message.lane.as_str().to_owned()),
    )
}

fn log_task_step(message: &TaskMessage, step: &'static str) {
    log_task_step_fields(
        message.task,
        message.job,
        message.worker.as_str(),
        message.lane.as_str(),
        step,
    );
}

fn log_task_step_fields(task: TaskId, job: JobId, worker: &str, lane: &str, step: &'static str) {
    let task_id = task.as_uuid().to_string();
    let job_id = job.as_uuid().to_string();
    orbit_log_fields::debug!(
        safe(TASK_ID) = task_id.as_str(),
        safe(JOB_ID) = job_id.as_str(),
        safe(TASK) = worker,
        safe(LANE) = lane,
        safe(PHASE) = step,
        "a task took a step in the engine"
    );
}

fn log_task_failure(message: &TaskMessage, failure: &Failure, next: &NextStep, duration: Duration) {
    let task_id = message.task.as_uuid().to_string();
    let job_id = message.job.as_uuid().to_string();
    match next {
        NextStep::Retry { after }
        | NextStep::Redeliver { after }
        | NextStep::PauseLane { after } => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = message.worker.as_str(),
            safe(LANE) = message.lane.as_str(),
            safe(PHASE) = "failed",
            safe(NEXT_STEP) = next.kind(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(RETRY_DELAY_S) = after.as_secs_f64(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task attempt failed"
        ),
        NextStep::MoveLane { to } => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = message.worker.as_str(),
            safe(LANE) = message.lane.as_str(),
            safe(TARGET_LANE) = to.as_str(),
            safe(PHASE) = "failed",
            safe(NEXT_STEP) = next.kind(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task attempt failed and moved to another lane"
        ),
        NextStep::DeadLetter { .. } => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = message.worker.as_str(),
            safe(LANE) = message.lane.as_str(),
            safe(PHASE) = "failed",
            safe(NEXT_STEP) = next.kind(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task attempt failed and dead-lettered"
        ),
    }
}

fn log_trigger_step_failure(
    planner: &'static str,
    kind: TriggerKind,
    phase: &'static str,
    failure: &Failure,
) {
    orbit_log_fields::warn!(
        safe(TASK) = planner,
        safe(TRIGGER) = kind.as_str(),
        safe(PHASE) = phase,
        safe(ERROR_TYPE) = failure.kind,
        expanded(ERROR_MESSAGE) = failure.message.as_str(),
        "a trigger of the engine failed"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeline_reads_its_own_clock_and_reuses_telemetry_instruments() {
        let timeline = Arc::new(Timeline::new(Arc::new(|| Duration::from_secs(7))));
        let base = Telemetry::default();
        let attached = base.clone().with_timeline(Some(Arc::clone(&timeline)));

        assert!(Arc::ptr_eq(&base.instruments, &attached.instruments));
        attached.record_reconcile_failed(
            "demo.reconciler",
            ReconcileFailure::ClaimFailed,
            &Failure::new("reconcile_claim_failed", "store down"),
        );
        attached.record_reconcile_failed(
            "demo.reconciler",
            ReconcileFailure::Failed,
            &Failure::new("reconcile_failed", "boom"),
        );

        assert_eq!(
            timeline.list_lines(),
            [
                "7s demo.reconciler claim failed: store down",
                "7s demo.reconciler reconcile failed: boom",
            ]
        );
    }
}
