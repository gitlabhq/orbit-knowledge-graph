use std::time::UNIX_EPOCH;

use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::api::config::format_duration;
use crate::api::lane::LaneId;
use crate::ports::observer::{
    EngineEvent, Observer, ReconcileEvent, ReconcileStep, TaskEvent, TaskStep, TriggerEvent,
    TriggerStep,
};

#[derive(Default)]
pub(super) struct Timeline {
    state: Mutex<TimelineState>,
    pub(super) changed: Notify,
}

#[derive(Default)]
struct TimelineState {
    lines: Vec<String>,
    open_runs: usize,
}

impl Timeline {
    pub(super) fn list_lines(&self) -> Vec<String> {
        self.state.lock().lines.clone()
    }

    pub(super) fn has_open_runs(&self) -> bool {
        self.state.lock().open_runs > 0
    }

    fn add_trigger_line(&self, event: &TriggerEvent) {
        let text = match &event.step {
            TriggerStep::Planned { .. }
            | TriggerStep::PlanFailed {
                retry_after: None, ..
            } => return,
            TriggerStep::PlanFailed {
                failure,
                retry_after: Some(retry_after),
                ..
            } => format!(
                "plan failed, retry in {}: {}",
                format_duration(*retry_after),
                failure.message
            ),
            TriggerStep::Dropped {
                events, failure, ..
            } => {
                let noun = if *events == 1 { "event" } else { "events" };
                format!("plan failed, dropped {events} {noun}: {}", failure.message)
            }
            TriggerStep::PullFailed { failure, .. } => format!("pull failed: {}", failure.message),
            TriggerStep::SettleFailed { failure, .. } => {
                format!("settle failed: {}", failure.message)
            }
            TriggerStep::ClaimFailed { failure, .. } => {
                format!("claim failed: {}", failure.message)
            }
        };
        let at = format_duration(event.at.duration_since(UNIX_EPOCH).unwrap_or_default());
        self.state
            .lock()
            .lines
            .push(format!("{at} {} {text}", event.planner));
        self.changed.notify_waiters();
    }
}

impl Timeline {
    fn add_reconcile_line(&self, event: &ReconcileEvent) {
        let text = match &event.step {
            ReconcileStep::Completed { .. } => return,
            ReconcileStep::Failed(failure) => format!("reconcile failed: {}", failure.message),
            ReconcileStep::TimedOut { limit } => {
                format!("reconcile timed out after {}", format_duration(*limit))
            }
            ReconcileStep::ClaimFailed(failure) => format!("claim failed: {}", failure.message),
        };
        let at = format_duration(event.at.duration_since(UNIX_EPOCH).unwrap_or_default());
        self.state
            .lock()
            .lines
            .push(format!("{at} {} {text}", event.reconciler));
        self.changed.notify_waiters();
    }
}

impl Observer for Timeline {
    fn observe(&self, event: &EngineEvent) {
        let event = match event {
            EngineEvent::Task(event) => event,
            EngineEvent::Trigger(event) => return self.add_trigger_line(event),
            EngineEvent::Reconcile(event) => return self.add_reconcile_line(event),
            EngineEvent::Lane(_) | EngineEvent::Slot(_) | EngineEvent::Pool(_) => return,
        };

        let mut state = self.state.lock();
        match &event.step {
            TaskStep::Delivered => state.open_runs += 1,
            TaskStep::Finished { .. }
            | TaskStep::Failed { .. }
            | TaskStep::GivenBack { .. }
            | TaskStep::Abandoned(_)
            | TaskStep::RenewalLost
            | TaskStep::RenewalFailed(_) => state.open_runs = state.open_runs.saturating_sub(1),
            TaskStep::Submitted { .. }
            | TaskStep::Published
            | TaskStep::LeaseAcquired(_)
            | TaskStep::Started { .. }
            | TaskStep::Renewed(_)
            | TaskStep::PortCallFailed(_) => {}
        }
        if let Some(text) = describe_step(&event.step) {
            state.lines.push(format_line(event, &text));
        }
        drop(state);

        self.changed.notify_waiters();
    }
}

fn describe_step(step: &TaskStep) -> Option<String> {
    match step {
        TaskStep::Submitted {
            already_pending: false,
        } => Some("submitted".to_owned()),
        TaskStep::Submitted {
            already_pending: true,
        } => Some("already pending".to_owned()),
        TaskStep::Started { attempt, .. } => Some(format!("started attempt {attempt}")),
        TaskStep::Finished { changed: true, .. } => Some("done".to_owned()),
        TaskStep::Finished { changed: false, .. } => Some("no change".to_owned()),
        TaskStep::Failed { failure, next, .. } => Some(format!(
            "{}, {}",
            failure.kind.replace('_', " "),
            next.describe()
        )),
        TaskStep::Published
        | TaskStep::Delivered
        | TaskStep::LeaseAcquired(_)
        | TaskStep::GivenBack { .. }
        | TaskStep::Renewed(_)
        | TaskStep::RenewalLost
        | TaskStep::RenewalFailed(_)
        | TaskStep::Abandoned(_)
        | TaskStep::PortCallFailed(_) => None,
    }
}

fn format_line(event: &TaskEvent, text: &str) -> String {
    let at = format_duration(event.at.duration_since(UNIX_EPOCH).unwrap_or_default());
    let lane = LaneId::new(event.task.worker.clone(), event.task.lane.clone());
    format!("{at} {lane} {key} {text}", key = event.task.key)
}
