use super::{
    EngineEvent, LaneEvent, LaneStep, Observer, ReconcileEvent, ReconcileStep, TaskEvent, TaskStep,
    TriggerEvent, TriggerStep,
};

pub(crate) struct LogObserver;

impl Observer for LogObserver {
    fn observe(&self, event: &EngineEvent) {
        match event {
            EngineEvent::Task(event) => log_task_event(event),
            EngineEvent::Lane(event) => log_lane_event(event),
            EngineEvent::Trigger(event) => log_trigger_event(event),
            EngineEvent::Reconcile(event) => log_reconcile_event(event),
        }
    }
}

fn log_task_event(event: &TaskEvent) {
    let task_id = event.task.id.as_uuid().to_string();
    let worker = event.task.worker.as_str();
    let step = event.step.name();
    match (&event.step, event.step.failure()) {
        (_, Some(failure)) => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(TASK) = worker,
            safe(PHASE) = step,
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task step of the engine failed"
        ),
        (TaskStep::Started { waited, .. }, None) => orbit_log_fields::debug!(
            safe(TASK_ID) = task_id.as_str(),
            safe(TASK) = worker,
            safe(PHASE) = step,
            safe(DURATION_S) = waited.as_secs_f64(),
            "a task started after it waited since its submit"
        ),
        (_, None) => orbit_log_fields::debug!(
            safe(TASK_ID) = task_id.as_str(),
            safe(TASK) = worker,
            safe(PHASE) = step,
            "a task took a step in the engine"
        ),
    }
}

fn log_lane_event(event: &LaneEvent) {
    match &event.step {
        LaneStep::PullFailed(failure) => orbit_log_fields::warn!(
            safe(TASK) = event.lane.worker(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "the pull of a lane failed"
        ),
    }
}

fn log_trigger_event(event: &TriggerEvent) {
    let (phase, failure) = match &event.step {
        TriggerStep::PullFailed(failure) => ("pull_failed", failure),
        TriggerStep::PlanFailed { failure, .. } => ("plan_failed", failure),
        TriggerStep::Dropped { failure, .. } => ("dropped", failure),
        TriggerStep::SettleFailed(failure) => ("settle_failed", failure),
        TriggerStep::ClaimFailed(failure) => ("claim_failed", failure),
    };
    orbit_log_fields::warn!(
        safe(TASK) = event.planner,
        safe(PHASE) = phase,
        safe(ERROR_TYPE) = failure.kind,
        expanded(ERROR_MESSAGE) = failure.message.as_str(),
        "a trigger of the engine failed"
    );
}

fn log_reconcile_event(event: &ReconcileEvent) {
    match &event.step {
        ReconcileStep::Failed(failure) | ReconcileStep::ClaimFailed(failure) => {
            orbit_log_fields::warn!(
                safe(TASK) = event.reconciler,
                safe(ERROR_TYPE) = failure.kind,
                expanded(ERROR_MESSAGE) = failure.message.as_str(),
                "a reconcile tick of the engine failed"
            );
        }
        ReconcileStep::TimedOut { limit } => orbit_log_fields::warn!(
            safe(TASK) = event.reconciler,
            safe(DURATION_S) = limit.as_secs_f64(),
            "a reconcile tick of the engine ran past its limit"
        ),
    }
}
