use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter, UpDownCounter};
use orbit_observability::indexer::engine_next::{self as engine, labels};

use super::{
    EngineEvent, LaneEvent, LaneStep, Observer, PoolEvent, PoolStep, ReconcileEvent, ReconcileStep,
    SlotEvent, SlotStep, TaskEvent, TaskStep, TriggerEvent, TriggerKind, TriggerStep,
};

#[derive(Clone)]
pub struct MetricsObserver {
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

impl MetricsObserver {
    pub fn new() -> Self {
        let meter = orbit_observability::meter();
        Self::with_meter(&meter)
    }

    pub fn with_meter(meter: &Meter) -> Self {
        Self {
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
        }
    }

    fn record_task(&self, event: &TaskEvent) {
        let worker = KeyValue::new(labels::WORKER, event.task.worker.clone());
        let lane = KeyValue::new(labels::LANE, event.task.lane.as_str().to_owned());
        match &event.step {
            TaskStep::Submitted { already_pending } => {
                let outcome = if *already_pending {
                    "already_pending"
                } else {
                    "added"
                };
                self.tasks_submitted
                    .add(1, &[worker, lane, KeyValue::new(labels::OUTCOME, outcome)]);
            }
            TaskStep::Started { waited, .. } => {
                self.task_wait_duration
                    .record(waited.as_secs_f64(), &[worker, lane]);
            }
            TaskStep::Finished {
                changed,
                duration,
                rows,
                ..
            } => {
                let outcome = if *changed { "done" } else { "no_change" };
                let attrs = [
                    worker.clone(),
                    lane.clone(),
                    KeyValue::new(labels::OUTCOME, outcome),
                ];
                self.tasks_finished.add(1, &attrs);
                self.task_duration.record(duration.as_secs_f64(), &attrs);
                if *rows > 0 {
                    self.task_rows.add(*rows, &[worker, lane]);
                }
            }
            TaskStep::Failed {
                failure,
                next,
                duration,
            } => {
                self.task_failures.add(
                    1,
                    &[
                        worker.clone(),
                        lane.clone(),
                        KeyValue::new(labels::ERROR_KIND, failure.kind),
                        KeyValue::new(labels::NEXT_STEP, next.kind()),
                    ],
                );
                self.task_duration.record(
                    duration.as_secs_f64(),
                    &[worker, lane, KeyValue::new(labels::OUTCOME, "failed")],
                );
            }
            TaskStep::GivenBack { .. } => {
                self.record_task_error(worker, lane, "given_back", "lease_held");
            }
            TaskStep::RenewalLost => {
                self.record_task_error(worker, lane, "renewal_lost", "lease_lost");
            }
            TaskStep::RenewalFailed(failure) => {
                self.record_task_error(worker, lane, "renewal_failed", failure.kind);
            }
            TaskStep::Abandoned(failure) => {
                self.record_task_error(worker, lane, "abandoned", failure.kind);
            }
            TaskStep::PortCallFailed(failure) => {
                self.record_task_error(worker, lane, "port_call_failed", failure.kind);
            }
            TaskStep::Published
            | TaskStep::Delivered
            | TaskStep::LeaseAcquired(_)
            | TaskStep::Renewed(_) => {}
        }
    }

    fn record_task_error(
        &self,
        worker: KeyValue,
        lane: KeyValue,
        step: &'static str,
        error_kind: &'static str,
    ) {
        self.task_errors.add(
            1,
            &[
                worker,
                lane,
                KeyValue::new(labels::STEP, step),
                KeyValue::new(labels::ERROR_KIND, error_kind),
            ],
        );
    }

    fn record_lane(&self, event: &LaneEvent) {
        match &event.step {
            LaneStep::PullFailed(failure) => {
                self.lane_pull_errors.add(
                    1,
                    &[
                        KeyValue::new(labels::WORKER, event.lane.worker().to_owned()),
                        KeyValue::new(labels::LANE, event.lane.lane().as_str().to_owned()),
                        KeyValue::new(labels::ERROR_KIND, failure.kind),
                    ],
                );
            }
            LaneStep::Panicked(_) => {
                self.lane_panics.add(
                    1,
                    &[
                        KeyValue::new(labels::WORKER, event.lane.worker().to_owned()),
                        KeyValue::new(labels::LANE, event.lane.lane().as_str().to_owned()),
                    ],
                );
            }
        }
    }

    fn record_slot(&self, event: &SlotEvent) {
        let delta = match event.step {
            SlotStep::Acquired => 1,
            SlotStep::Released => -1,
        };
        self.active_slots.add(
            delta,
            &[
                KeyValue::new(labels::WORKER, event.lane.worker().to_owned()),
                KeyValue::new(labels::LANE, event.lane.lane().as_str().to_owned()),
            ],
        );
    }

    fn record_pool(&self, event: &PoolEvent) {
        let pool = KeyValue::new(labels::POOL, event.pool.clone());
        match event.step {
            PoolStep::Acquired { waited } => {
                self.pool_wait_duration.record(
                    waited.as_secs_f64(),
                    &[pool.clone(), KeyValue::new(labels::OUTCOME, "acquired")],
                );
                self.active_pool_permits.add(1, &[pool]);
            }
            PoolStep::TimedOut { waited } => {
                self.pool_wait_duration.record(
                    waited.as_secs_f64(),
                    &[pool, KeyValue::new(labels::OUTCOME, "timed_out")],
                );
            }
            PoolStep::Released => {
                self.active_pool_permits.add(-1, &[pool]);
            }
            PoolStep::Lost => {
                self.pool_permit_losses.add(1, &[pool]);
            }
        }
    }

    fn record_trigger(&self, event: &TriggerEvent) {
        let planner = KeyValue::new(labels::PLANNER, event.planner);
        match &event.step {
            TriggerStep::Planned {
                kind,
                duration,
                tasks,
                ..
            } => {
                let trigger = KeyValue::new(labels::TRIGGER, kind.as_str());
                self.trigger_runs.add(
                    1,
                    &[
                        planner.clone(),
                        trigger.clone(),
                        KeyValue::new(labels::OUTCOME, "ok"),
                    ],
                );
                self.trigger_duration
                    .record(duration.as_secs_f64(), &[planner.clone(), trigger.clone()]);
                if *tasks > 0 {
                    let count = u64::try_from(*tasks).unwrap_or(u64::MAX);
                    self.trigger_tasks_submitted.add(count, &[planner, trigger]);
                }
            }
            TriggerStep::PlanFailed { kind, .. } => {
                self.trigger_runs.add(
                    1,
                    &[
                        planner,
                        KeyValue::new(labels::TRIGGER, kind.as_str()),
                        KeyValue::new(labels::OUTCOME, "failed"),
                    ],
                );
            }
            TriggerStep::Dropped { kind, events, .. } => {
                let count = u64::try_from(*events).unwrap_or(u64::MAX);
                self.trigger_events_dropped.add(
                    count,
                    &[planner, KeyValue::new(labels::TRIGGER, kind.as_str())],
                );
            }
            TriggerStep::PullFailed { kind, failure } => {
                self.record_trigger_error(planner, *kind, "pull_failed", failure.kind);
            }
            TriggerStep::SettleFailed { kind, failure } => {
                self.record_trigger_error(planner, *kind, "settle_failed", failure.kind);
            }
            TriggerStep::ClaimFailed { kind, failure } => {
                self.record_trigger_error(planner, *kind, "claim_failed", failure.kind);
            }
        }
    }

    fn record_trigger_error(
        &self,
        planner: KeyValue,
        kind: TriggerKind,
        step: &'static str,
        error_kind: &'static str,
    ) {
        self.trigger_errors.add(
            1,
            &[
                planner,
                KeyValue::new(labels::TRIGGER, kind.as_str()),
                KeyValue::new(labels::STEP, step),
                KeyValue::new(labels::ERROR_KIND, error_kind),
            ],
        );
    }

    fn record_reconcile(&self, event: &ReconcileEvent) {
        let reconciler = KeyValue::new(labels::RECONCILER, event.reconciler);
        match &event.step {
            ReconcileStep::Completed { duration } => {
                self.reconcile_runs.add(
                    1,
                    &[reconciler.clone(), KeyValue::new(labels::OUTCOME, "ok")],
                );
                self.reconcile_duration
                    .record(duration.as_secs_f64(), &[reconciler]);
            }
            ReconcileStep::Failed(_) => {
                self.reconcile_runs
                    .add(1, &[reconciler, KeyValue::new(labels::OUTCOME, "failed")]);
            }
            ReconcileStep::TimedOut { limit } => {
                self.reconcile_runs.add(
                    1,
                    &[
                        reconciler.clone(),
                        KeyValue::new(labels::OUTCOME, "timed_out"),
                    ],
                );
                self.reconcile_duration
                    .record(limit.as_secs_f64(), &[reconciler]);
            }
            ReconcileStep::ClaimFailed(_) => {
                self.reconcile_runs.add(
                    1,
                    &[reconciler, KeyValue::new(labels::OUTCOME, "claim_failed")],
                );
            }
        }
    }
}

impl Default for MetricsObserver {
    fn default() -> Self {
        Self::new()
    }
}

impl Observer for MetricsObserver {
    fn observe(&self, event: &EngineEvent) {
        match event {
            EngineEvent::Task(event) => self.record_task(event),
            EngineEvent::Lane(event) => self.record_lane(event),
            EngineEvent::Slot(event) => self.record_slot(event),
            EngineEvent::Pool(event) => self.record_pool(event),
            EngineEvent::Trigger(event) => self.record_trigger(event),
            EngineEvent::Reconcile(event) => self.record_reconcile(event),
        }
    }
}
