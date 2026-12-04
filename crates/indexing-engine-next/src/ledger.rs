use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::bail;
use async_trait::async_trait;

use crate::lane::Lane;
use crate::payload::{Key, Tenant};
use crate::task::{JobId, TaskId, TaskMessage};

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

impl LedgerEntry {
    pub(crate) fn submitted(message: &TaskMessage) -> Self {
        Self::TaskSubmitted {
            job: message.job,
            task: message.task,
            tenant: message.tenant.clone(),
            worker: message.worker.clone(),
            key: message.key.clone(),
        }
    }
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

    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>>;
}

pub struct LogLedger;

#[async_trait]
impl<L: Ledger + ?Sized> Ledger for Arc<L> {
    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()> {
        L::record(self, entry).await
    }

    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        L::last_job(self, tenant, worker, key).await
    }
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
            LedgerEntry::TaskSubmitted { .. } => {}
            LedgerEntry::TaskEnded(end) => log_task_end(&end),
        }
        Ok(())
    }

    async fn last_job(&self, _: &Tenant, _: &str, _: &Key) -> anyhow::Result<Option<JobSummary>> {
        bail!("the log ledger keeps no jobs")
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
