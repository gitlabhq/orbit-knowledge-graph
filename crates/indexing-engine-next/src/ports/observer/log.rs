use std::time::Duration;

use super::{
    EngineEvent, Failure, LaneEvent, LaneStep, NextStep, Observer, PoolEvent, PoolStep,
    ReconcileEvent, ReconcileStep, TaskEvent, TaskStep, TriggerEvent, TriggerKind, TriggerStep,
};

const POOL_WAIT_LOG_THRESHOLD: Duration = Duration::from_millis(10);

pub(crate) struct LogObserver;

impl Observer for LogObserver {
    fn observe(&self, event: &EngineEvent) {
        match event {
            EngineEvent::Task(event) => log_task_event(event),
            EngineEvent::Lane(event) => log_lane_event(event),
            EngineEvent::Slot(_) => {}
            EngineEvent::Pool(event) => log_pool_event(event),
            EngineEvent::Trigger(event) => log_trigger_event(event),
            EngineEvent::Reconcile(event) => log_reconcile_event(event),
        }
    }
}

fn log_task_event(event: &TaskEvent) {
    let task_id = event.task.id.as_uuid().to_string();
    let job_id = event.task.job.as_uuid().to_string();
    let worker = event.task.worker.as_str();
    let lane = event.task.lane.as_str();
    let step = event.step.name();
    match &event.step {
        TaskStep::Failed {
            failure,
            next,
            duration,
        } => log_task_failure(&task_id, &job_id, worker, lane, failure, next, *duration),
        TaskStep::RenewalFailed(failure)
        | TaskStep::Abandoned(failure)
        | TaskStep::PortCallFailed(failure) => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = worker,
            safe(LANE) = lane,
            safe(PHASE) = step,
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task step of the engine failed"
        ),
        TaskStep::RenewalLost => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = worker,
            safe(LANE) = lane,
            safe(PHASE) = step,
            "a task lost its lease while running"
        ),
        TaskStep::Started {
            waited, attempt, ..
        } => orbit_log_fields::debug!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = worker,
            safe(LANE) = lane,
            safe(PHASE) = step,
            safe(ATTEMPT) = *attempt,
            safe(WAIT_DURATION_S) = waited.as_secs_f64(),
            "a task started after it waited since its submit"
        ),
        TaskStep::Finished {
            changed,
            duration,
            rows,
            ..
        } => {
            let outcome = if *changed { "done" } else { "no_change" };
            orbit_log_fields::debug!(
                safe(TASK_ID) = task_id.as_str(),
                safe(JOB_ID) = job_id.as_str(),
                safe(TASK) = worker,
                safe(LANE) = lane,
                safe(PHASE) = step,
                safe(OUTCOME) = outcome,
                safe(DURATION_S) = duration.as_secs_f64(),
                safe(ROW_COUNT) = *rows,
                "a task of the engine completed"
            );
        }
        TaskStep::Submitted { .. }
        | TaskStep::Published
        | TaskStep::Delivered
        | TaskStep::LeaseAcquired(_)
        | TaskStep::GivenBack { .. }
        | TaskStep::Renewed(_) => orbit_log_fields::debug!(
            safe(TASK_ID) = task_id.as_str(),
            safe(JOB_ID) = job_id.as_str(),
            safe(TASK) = worker,
            safe(LANE) = lane,
            safe(PHASE) = step,
            "a task took a step in the engine"
        ),
    }
}

fn log_task_failure(
    task_id: &str,
    job_id: &str,
    worker: &str,
    lane: &str,
    failure: &Failure,
    next: &NextStep,
    duration: Duration,
) {
    match next {
        NextStep::Retry { after }
        | NextStep::Redeliver { after }
        | NextStep::PauseLane { after } => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id,
            safe(JOB_ID) = job_id,
            safe(TASK) = worker,
            safe(LANE) = lane,
            safe(PHASE) = "failed",
            safe(NEXT_STEP) = next.kind(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(RETRY_DELAY_S) = after.as_secs_f64(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task attempt failed"
        ),
        NextStep::MoveLane { to } => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id,
            safe(JOB_ID) = job_id,
            safe(TASK) = worker,
            safe(LANE) = lane,
            safe(TARGET_LANE) = to.as_str(),
            safe(PHASE) = "failed",
            safe(NEXT_STEP) = next.kind(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task attempt failed and moved to another lane"
        ),
        NextStep::DeadLetter { .. } => orbit_log_fields::warn!(
            safe(TASK_ID) = task_id,
            safe(JOB_ID) = job_id,
            safe(TASK) = worker,
            safe(LANE) = lane,
            safe(PHASE) = "failed",
            safe(NEXT_STEP) = next.kind(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a task attempt failed and dead-lettered"
        ),
    }
}

fn log_lane_event(event: &LaneEvent) {
    match &event.step {
        LaneStep::PullFailed(failure) => orbit_log_fields::warn!(
            safe(TASK) = event.lane.worker(),
            safe(LANE) = event.lane.lane().as_str(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "the pull of a lane failed"
        ),
        LaneStep::Panicked(failure) => orbit_log_fields::error!(
            safe(TASK) = event.lane.worker(),
            safe(LANE) = event.lane.lane().as_str(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a lane loop panicked and will restart"
        ),
    }
}

fn log_pool_event(event: &PoolEvent) {
    match event.step {
        PoolStep::Acquired { waited } if waited >= POOL_WAIT_LOG_THRESHOLD => {
            orbit_log_fields::debug!(
                safe(POOL) = event.pool.as_str(),
                safe(WAIT_DURATION_S) = waited.as_secs_f64(),
                "a task waited for a pool permit"
            );
        }
        PoolStep::TimedOut { waited } => orbit_log_fields::warn!(
            safe(POOL) = event.pool.as_str(),
            safe(WAIT_DURATION_S) = waited.as_secs_f64(),
            "a task timed out waiting for a pool permit"
        ),
        PoolStep::Lost => orbit_log_fields::warn!(
            safe(POOL) = event.pool.as_str(),
            "a shared pool permit lost its lease"
        ),
        PoolStep::Acquired { .. } | PoolStep::Released => {}
    }
}

fn log_trigger_event(event: &TriggerEvent) {
    match &event.step {
        TriggerStep::Planned {
            kind,
            duration,
            tasks,
            events,
        } => orbit_log_fields::debug!(
            safe(TASK) = event.planner,
            safe(TRIGGER) = kind.as_str(),
            safe(DURATION_S) = duration.as_secs_f64(),
            safe(COUNT) = *tasks,
            safe(BATCH_SIZE) = *events,
            "a planner of the engine ran"
        ),
        TriggerStep::PlanFailed {
            kind,
            failure,
            retry_after: Some(retry_after),
        } => orbit_log_fields::warn!(
            safe(TASK) = event.planner,
            safe(TRIGGER) = kind.as_str(),
            safe(PHASE) = "plan_failed",
            safe(RETRY_DELAY_S) = retry_after.as_secs_f64(),
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a trigger of the engine failed"
        ),
        TriggerStep::PlanFailed {
            kind,
            failure,
            retry_after: None,
        } => log_trigger_step_failure(event.planner, *kind, "plan_failed", failure),
        TriggerStep::Dropped {
            kind,
            events,
            failure,
        } => orbit_log_fields::warn!(
            safe(TASK) = event.planner,
            safe(TRIGGER) = kind.as_str(),
            safe(PHASE) = "dropped",
            safe(COUNT) = *events,
            safe(ERROR_TYPE) = failure.kind,
            expanded(ERROR_MESSAGE) = failure.message.as_str(),
            "a trigger of the engine dropped events"
        ),
        TriggerStep::PullFailed { kind, failure } => {
            log_trigger_step_failure(event.planner, *kind, "pull_failed", failure)
        }
        TriggerStep::SettleFailed { kind, failure } => {
            log_trigger_step_failure(event.planner, *kind, "settle_failed", failure)
        }
        TriggerStep::ClaimFailed { kind, failure } => {
            log_trigger_step_failure(event.planner, *kind, "claim_failed", failure)
        }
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

fn log_reconcile_event(event: &ReconcileEvent) {
    match &event.step {
        ReconcileStep::Completed { duration } => orbit_log_fields::debug!(
            safe(TASK) = event.reconciler,
            safe(DURATION_S) = duration.as_secs_f64(),
            "a reconcile tick of the engine completed"
        ),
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
