use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::lane::Lane;
use crate::payload::{Key, Tenant};
use crate::task::TaskId;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobId(Uuid);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LedgerEntry {
    TaskSubmitted {
        job: JobId,
        task: TaskId,
        tenant: Tenant,
        worker: String,
        key: Key,
    },
    TaskEnded(TaskEnd),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskEnd {
    pub job: JobId,
    pub task: TaskId,
    pub worker: String,
    pub key: Key,
    pub lane: Lane,
    pub attempts: u16,
    pub rows: BTreeMap<&'static str, u64>,
    pub result: TaskResult,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskResult {
    Done,
    NoChange,
    DeadLetter { class: &'static str, reason: String },
}

#[async_trait]
pub trait Ledger: Send + Sync {
    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()>;
}

pub struct LogLedger;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobSummary {
    status: JobStatus,
    tasks: u32,
    rows: BTreeMap<&'static str, u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JobStatus {
    Running,
    Done,
    Failed,
}

impl JobId {
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }

    pub(crate) fn open() -> Self {
        Self(Uuid::now_v7())
    }
}

impl JobSummary {
    pub(crate) fn new(status: JobStatus, tasks: u32, rows: BTreeMap<&'static str, u64>) -> Self {
        Self {
            status,
            tasks,
            rows,
        }
    }

    pub fn is_running(&self) -> bool {
        self.status == JobStatus::Running
    }

    pub fn is_done(&self) -> bool {
        self.status == JobStatus::Done
    }

    pub fn is_failed(&self) -> bool {
        self.status == JobStatus::Failed
    }

    pub fn count_tasks(&self) -> u32 {
        self.tasks
    }

    pub fn count_rows(&self, label: &str) -> u64 {
        self.rows.get(label).copied().unwrap_or(0)
    }
}

#[async_trait]
impl Ledger for LogLedger {
    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()> {
        match entry {
            LedgerEntry::TaskSubmitted { task, worker, .. } => {
                let task_id = task.as_uuid().to_string();
                orbit_log_fields::debug!(
                    safe(TASK) = worker.as_str(),
                    safe(TASK_ID) = task_id.as_str(),
                    safe(PHASE) = "submitted",
                    "the engine submitted a task"
                );
            }
            LedgerEntry::TaskEnded(end) => log_task_end(&end),
        }
        Ok(())
    }
}

fn log_task_end(end: &TaskEnd) {
    let task_id = end.task.as_uuid().to_string();
    let rows: u64 = end.rows.values().sum();
    match &end.result {
        TaskResult::Done => orbit_log_fields::info!(
            safe(TASK) = end.worker.as_str(),
            safe(TASK_ID) = task_id.as_str(),
            safe(PHASE) = "done",
            safe(ATTEMPT) = end.attempts,
            safe(ROW_COUNT) = rows,
            "a task of the engine finished"
        ),
        TaskResult::NoChange => orbit_log_fields::info!(
            safe(TASK) = end.worker.as_str(),
            safe(TASK_ID) = task_id.as_str(),
            safe(PHASE) = "no_change",
            safe(ATTEMPT) = end.attempts,
            "a task of the engine finished with no change"
        ),
        TaskResult::DeadLetter { class, reason } => orbit_log_fields::warn!(
            safe(TASK) = end.worker.as_str(),
            safe(TASK_ID) = task_id.as_str(),
            safe(PHASE) = "dead_letter",
            safe(ATTEMPT) = end.attempts,
            safe(ERROR_TYPE) = *class,
            expanded(ERROR_MESSAGE) = reason.as_str(),
            "a task of the engine dead-lettered"
        ),
    }
}
