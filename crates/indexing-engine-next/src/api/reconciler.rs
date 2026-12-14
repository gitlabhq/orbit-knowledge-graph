use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use super::payload::{Key, Tenant};
use super::planner::Planner;
use super::worker::Worker;

pub(crate) const TICK_LIMIT: Duration = Duration::from_secs(30);

#[async_trait]
pub trait Reconciler: Send + Sync + 'static {
    const NAME: &'static str;
    const WRITES: &'static [&'static str];
    const EVERY: Duration;

    async fn reconcile(&self, ctx: &ReconcileContext) -> Result<(), ReconcileError>;
}

pub struct ReconcileContext {
    host: Arc<dyn ReconcileHost>,
}

pub struct ReconcileError(anyhow::Error);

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

#[async_trait]
pub(crate) trait ReconcileHost: Send + Sync {
    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &'static str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>>;
    async fn replan(
        &self,
        planner: &'static str,
        tenant: &Tenant,
        keys: Vec<Key>,
    ) -> anyhow::Result<()>;
    async fn campaign(&self, planner: &'static str, tag: &str) -> anyhow::Result<()>;
}

impl ReconcileContext {
    pub(crate) fn new(host: Arc<dyn ReconcileHost>) -> Self {
        Self { host }
    }

    pub async fn last_job<W: Worker>(
        &self,
        tenant: &Tenant,
        key: &Key,
    ) -> Result<Option<JobSummary>, ReconcileError> {
        Ok(self.host.last_job(tenant, W::NAME, key).await?)
    }

    pub async fn replan<P: Planner>(
        &self,
        tenant: &Tenant,
        keys: Vec<Key>,
    ) -> Result<(), ReconcileError> {
        Ok(self.host.replan(P::NAME, tenant, keys).await?)
    }

    pub async fn campaign<P: Planner>(&self, tag: &str) -> Result<(), ReconcileError> {
        Ok(self.host.campaign(P::NAME, tag).await?)
    }
}

impl JobSummary {
    #[cfg(any(test, feature = "testkit"))]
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

impl<E: Into<anyhow::Error>> From<E> for ReconcileError {
    fn from(error: E) -> Self {
        Self(error.into())
    }
}

impl fmt::Display for ReconcileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:#}", self.0)
    }
}

impl fmt::Debug for ReconcileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}
