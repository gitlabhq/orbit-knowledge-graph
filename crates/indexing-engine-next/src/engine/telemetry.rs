use std::sync::Arc;
use std::time::{Duration, SystemTime};

#[cfg(any(test, feature = "testkit"))]
use std::time::UNIX_EPOCH;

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
#[cfg(any(test, feature = "testkit"))]
use crate::engine::schedule::elapsed_since;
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

#[cfg(any(test, feature = "testkit"))]
#[derive(Default)]
pub(crate) struct Timeline {
    state: Mutex<TimelineState>,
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

    fn push_line(&self, at: SystemTime, subject: &str, text: &str) {
        let elapsed = format_duration(elapsed_since(UNIX_EPOCH, at));
        self.state
            .lock()
            .lines
            .push(format!("{elapsed} {subject} {text}"));
        self.changed.notify_waiters();
    }

    fn push_task_line(&self, message: &TaskMessage, at: SystemTime, text: &str) {
        let lane = LaneId::new(message.worker.clone(), message.lane.clone());
        let subject = format!("{lane} {}", message.key);
        self.push_line(at, &subject, text);
    }
}

#[derive(Clone)]
pub(crate) struct Telemetry(Arc<Instruments>);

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
    #[cfg(any(test, feature = "testkit"))]
    timeline: Option<Arc<Timeline>>,
}

impl Default for Telemetry {
    fn default() -> Self {
        let meter = orbit_observability::meter();
        Self::with_meter(&meter)
    }
}

impl Telemetry {
    pub(crate) fn with_meter(meter: &Meter) -> Self {
        Self(Arc::new(Instruments {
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
            #[cfg(any(test, feature = "testkit"))]
            timeline: None,
        }))
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn with_timeline(self, timeline: Option<Arc<Timeline>>) -> Self {
        let Some(timeline) = timeline else {
            return self;
        };
        let inner = self.0;
        Self(Arc::new(Instruments {
            tasks_submitted: inner.tasks_submitted.clone(),
            tasks_finished: inner.tasks_finished.clone(),
            task_duration: inner.task_duration.clone(),
            task_wait_duration: inner.task_wait_duration.clone(),
            task_rows: inner.task_rows.clone(),
            task_failures: inner.task_failures.clone(),
            task_errors: inner.task_errors.clone(),
            active_slots: inner.active_slots.clone(),
            lane_pull_errors: inner.lane_pull_errors.clone(),
            lane_panics: inner.lane_panics.clone(),
            pool_wait_duration: inner.pool_wait_duration.clone(),
            active_pool_permits: inner.active_pool_permits.clone(),
            pool_permit_losses: inner.pool_permit_losses.clone(),
            trigger_runs: inner.trigger_runs.clone(),
            trigger_errors: inner.trigger_errors.clone(),
            trigger_duration: inner.trigger_duration.clone(),
            trigger_tasks_submitted: inner.trigger_tasks_submitted.clone(),
            trigger_events_dropped: inner.trigger_events_dropped.clone(),
            reconcile_runs: inner.reconcile_runs.clone(),
            reconcile_duration: inner.reconcile_duration.clone(),
            timeline: Some(timeline),
        }))
    }

    pub(crate) fn record_task_submitted(
        &self,
        message: &TaskMessage,
        at: SystemTime,
        already_pending: bool,
    ) {
        log_task_step(message, "submitted");
        let outcome = if already_pending {
            "already_pending"
        } else {
            "added"
        };
        let (worker, lane) = task_labels(message);
        self.0
            .tasks_submitted
            .add(1, &[worker, lane, KeyValue::new(labels::OUTCOME, outcome)]);
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            let text = if already_pending {
                "already pending"
            } else {
                "submitted"
            };
            timeline.push_task_line(message, at, text);
        }
        let _ = at;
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
        if let Some(timeline) = &self.0.timeline {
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
        at: SystemTime,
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
        self.0
            .task_wait_duration
            .record(waited.as_secs_f64(), &[worker, lane]);
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            timeline.push_task_line(message, at, &format!("started attempt {attempt}"));
        }
        let _ = at;
    }

    pub(crate) fn record_task_finished(
        &self,
        message: &TaskMessage,
        at: SystemTime,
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
        self.0.tasks_finished.add(1, &attrs);
        self.0.task_duration.record(duration.as_secs_f64(), &attrs);
        if rows > 0 {
            self.0.task_rows.add(rows, &[worker, lane]);
        }
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            let text = if changed { "done" } else { "no change" };
            timeline.push_task_line(message, at, text);
            timeline.close_run();
        }
        let _ = at;
    }

    pub(crate) fn record_task_failed(
        &self,
        message: &TaskMessage,
        at: SystemTime,
        failure: &Failure,
        next: &NextStep,
        duration: Duration,
    ) {
        log_task_failure(message, failure, next, duration);
        let (worker, lane) = task_labels(message);
        self.0.task_failures.add(
            1,
            &[
                worker.clone(),
                lane.clone(),
                KeyValue::new(labels::ERROR_KIND, failure.kind),
                KeyValue::new(labels::NEXT_STEP, next.kind()),
            ],
        );
        self.0.task_duration.record(
            duration.as_secs_f64(),
            &[worker, lane, KeyValue::new(labels::OUTCOME, "failed")],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            let text = format!("{}, {}", failure.kind.replace('_', " "), next.describe());
            timeline.push_task_line(message, at, &text);
            timeline.close_run();
        }
        let _ = at;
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
        self.0.lane_pull_errors.add(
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
        self.0.lane_panics.add(
            1,
            &[
                KeyValue::new(labels::WORKER, lane.worker().to_owned()),
                KeyValue::new(labels::LANE, lane.lane().as_str().to_owned()),
            ],
        );
    }

    pub(crate) fn record_slot_delta(&self, lane: &LaneId, delta: i64) {
        self.0.active_slots.add(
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
        self.0.pool_wait_duration.record(
            waited.as_secs_f64(),
            &[label.clone(), KeyValue::new(labels::OUTCOME, "acquired")],
        );
        self.0.active_pool_permits.add(1, &[label]);
    }

    pub(crate) fn record_pool_timed_out(&self, pool: &str, waited: Duration) {
        orbit_log_fields::warn!(
            safe(POOL) = pool,
            safe(WAIT_DURATION_S) = waited.as_secs_f64(),
            "a task timed out waiting for a pool permit"
        );
        self.0.pool_wait_duration.record(
            waited.as_secs_f64(),
            &[
                KeyValue::new(labels::POOL, pool.to_owned()),
                KeyValue::new(labels::OUTCOME, "timed_out"),
            ],
        );
    }

    pub(crate) fn record_pool_lost(&self, pool: &str) {
        orbit_log_fields::warn!(safe(POOL) = pool, "a shared pool permit lost its lease");
        self.0
            .pool_permit_losses
            .add(1, &[KeyValue::new(labels::POOL, pool.to_owned())]);
    }

    pub(crate) fn record_pool_released(&self, pool: &str) {
        self.0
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
        self.0.trigger_runs.add(
            1,
            &[
                planner_kv.clone(),
                trigger_kv.clone(),
                KeyValue::new(labels::OUTCOME, "ok"),
            ],
        );
        self.0.trigger_duration.record(
            duration.as_secs_f64(),
            &[planner_kv.clone(), trigger_kv.clone()],
        );
        if tasks > 0 {
            let count = u64::try_from(tasks).unwrap_or(u64::MAX);
            self.0
                .trigger_tasks_submitted
                .add(count, &[planner_kv, trigger_kv]);
        }
    }

    pub(crate) fn record_trigger_plan_failed(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        at: SystemTime,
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
            if let Some(timeline) = &self.0.timeline {
                let text = format!(
                    "plan failed, retry in {}: {}",
                    format_duration(delay),
                    failure.message
                );
                timeline.push_line(at, planner, &text);
            }
        } else {
            log_trigger_step_failure(planner, kind, "plan_failed", failure);
        }
        self.0.trigger_runs.add(
            1,
            &[
                KeyValue::new(labels::PLANNER, planner),
                KeyValue::new(labels::TRIGGER, kind.as_str()),
                KeyValue::new(labels::OUTCOME, "failed"),
            ],
        );
        let _ = at;
    }

    pub(crate) fn record_trigger_dropped(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        at: SystemTime,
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
        self.0.trigger_events_dropped.add(
            count,
            &[
                KeyValue::new(labels::PLANNER, planner),
                KeyValue::new(labels::TRIGGER, kind.as_str()),
            ],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            let noun = if events == 1 { "event" } else { "events" };
            let text = format!("plan failed, dropped {events} {noun}: {}", failure.message);
            timeline.push_line(at, planner, &text);
        }
        let _ = at;
    }

    pub(crate) fn record_trigger_error(
        &self,
        planner: &'static str,
        kind: TriggerKind,
        step: &'static str,
        at: SystemTime,
        failure: &Failure,
    ) {
        log_trigger_step_failure(planner, kind, step, failure);
        self.0.trigger_errors.add(
            1,
            &[
                KeyValue::new(labels::PLANNER, planner),
                KeyValue::new(labels::TRIGGER, kind.as_str()),
                KeyValue::new(labels::STEP, step),
                KeyValue::new(labels::ERROR_KIND, failure.kind),
            ],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            let label = step.replace('_', " ");
            timeline.push_line(at, planner, &format!("{label}: {}", failure.message));
        }
        let _ = at;
    }

    pub(crate) fn record_reconcile_completed(&self, reconciler: &'static str, duration: Duration) {
        orbit_log_fields::debug!(
            safe(TASK) = reconciler,
            safe(DURATION_S) = duration.as_secs_f64(),
            "a reconcile tick of the engine completed"
        );
        let label = KeyValue::new(labels::RECONCILER, reconciler);
        self.0
            .reconcile_runs
            .add(1, &[label.clone(), KeyValue::new(labels::OUTCOME, "ok")]);
        self.0
            .reconcile_duration
            .record(duration.as_secs_f64(), &[label]);
    }

    pub(crate) fn record_reconcile_failed(
        &self,
        reconciler: &'static str,
        at: SystemTime,
        outcome: &'static str,
        failure: &Failure,
    ) {
        orbit_log_fields::warn!(
            safe(TASK) = reconciler,
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a reconcile tick of the engine failed"
        );
        self.0.reconcile_runs.add(
            1,
            &[
                KeyValue::new(labels::RECONCILER, reconciler),
                KeyValue::new(labels::OUTCOME, outcome),
            ],
        );
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            let prefix = if outcome == "claim_failed" {
                "claim failed"
            } else {
                "reconcile failed"
            };
            timeline.push_line(at, reconciler, &format!("{prefix}: {}", failure.message));
        }
        let _ = at;
    }

    pub(crate) fn record_reconcile_timed_out(
        &self,
        reconciler: &'static str,
        at: SystemTime,
        limit: Duration,
    ) {
        orbit_log_fields::warn!(
            safe(TASK) = reconciler,
            safe(DURATION_S) = limit.as_secs_f64(),
            "a reconcile tick of the engine ran past its limit"
        );
        let label = KeyValue::new(labels::RECONCILER, reconciler);
        self.0.reconcile_runs.add(
            1,
            &[label.clone(), KeyValue::new(labels::OUTCOME, "timed_out")],
        );
        self.0
            .reconcile_duration
            .record(limit.as_secs_f64(), &[label]);
        #[cfg(any(test, feature = "testkit"))]
        if let Some(timeline) = &self.0.timeline {
            let text = format!("reconcile timed out after {}", format_duration(limit));
            timeline.push_line(at, reconciler, &text);
        }
        let _ = at;
    }

    fn increment_task_error(
        &self,
        message: &TaskMessage,
        step: &'static str,
        error_kind: &'static str,
    ) {
        let (worker, lane) = task_labels(message);
        self.0.task_errors.add(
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
        if let Some(timeline) = &self.0.timeline {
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
