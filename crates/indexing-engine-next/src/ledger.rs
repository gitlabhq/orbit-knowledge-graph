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
    async fn find_last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>>;
}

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
