use std::collections::HashSet;
use std::time::UNIX_EPOCH;

use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::config::format_duration;
use crate::event::{EngineEvent, Observer, TaskEvent, TaskStep};
use crate::lane::LaneId;
use crate::task::TaskId;

#[derive(Default)]
pub(super) struct Timeline {
    state: Mutex<TimelineState>,
    pub(super) changed: Notify,
}

#[derive(Default)]
struct TimelineState {
    lines: Vec<String>,
    open_runs: usize,
    unreadable_progress: HashSet<TaskId>,
}

impl Timeline {
    pub(super) fn list_lines(&self) -> Vec<String> {
        self.state.lock().lines.clone()
    }

    pub(super) fn has_open_runs(&self) -> bool {
        self.state.lock().open_runs > 0
    }

    pub(super) fn could_not_read_progress_of(&self, task: &TaskId) -> bool {
        self.state.lock().unreadable_progress.contains(task)
    }
}

impl Observer for Timeline {
    fn observe(&self, event: &EngineEvent) {
        let EngineEvent::Task(event) = event else {
            return;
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
            | TaskStep::Renewed(_) => {}
            TaskStep::PortCallFailed(failure) => {
                if failure.kind == "progress_read_failed" {
                    state.unreadable_progress.insert(event.task.id);
                }
            }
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
        TaskStep::Failed { failure, next } => Some(format!(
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
