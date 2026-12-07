use std::collections::{BTreeMap, HashMap, HashSet};

use async_trait::async_trait;
use parking_lot::Mutex;

use crate::api::lane::Lane;
use crate::api::payload::{Key, Tenant};
use crate::api::reconciler::{JobStatus, JobSummary};
use crate::api::{JobId, TaskId};
use crate::ports::ledger::{Ledger, LedgerEntry, TaskEnd, TaskResult};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskSummary {
    pub task: TaskId,
    pub replay_of: Option<TaskId>,
    pub key: Key,
    pub lane: Lane,
    pub attempts: u16,
    pub error_class: Option<&'static str>,
    pub error_message: Option<String>,
}

#[derive(Default)]
pub struct MemoryLedger {
    state: Mutex<LedgerState>,
}

#[derive(Default)]
struct LedgerState {
    jobs: Vec<JobRecord>,
    tasks: Vec<TaskEnd>,
    replays: HashMap<TaskId, TaskId>,
    submitted: HashSet<TaskId>,
    ended: HashSet<TaskId>,
}

struct JobRecord {
    job: JobId,
    tenant: Tenant,
    worker: String,
    key: Key,
    open_tasks: u32,
    tasks: u32,
    failed: bool,
    rows: BTreeMap<&'static str, u64>,
}

impl MemoryLedger {
    pub fn find_tasks(&self, worker: &str) -> Vec<TaskSummary> {
        let state = self.state.lock();
        state
            .tasks
            .iter()
            .filter(|end| end.worker == worker)
            .map(|end| summarize_task(end, state.replays.get(&end.task).copied()))
            .collect()
    }

    pub fn read_task_end(&self, tenant: &Tenant, task: TaskId) -> Option<TaskEnd> {
        let state = self.state.lock();
        state
            .tasks
            .iter()
            .find(|end| &end.tenant == tenant && end.task == task)
            .cloned()
    }

    pub fn read_last_job(&self, tenant: &Tenant, worker: &str, key: &Key) -> Option<JobSummary> {
        let state = self.state.lock();
        state
            .jobs
            .iter()
            .rev()
            .find(|job| &job.tenant == tenant && job.worker == worker && &job.key == key)
            .map(JobRecord::summarize)
    }
}

#[async_trait]
impl Ledger for MemoryLedger {
    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        Ok(self.read_last_job(tenant, worker, key))
    }

    async fn task_end(&self, tenant: &Tenant, task: TaskId) -> anyhow::Result<Option<TaskEnd>> {
        Ok(self.read_task_end(tenant, task))
    }

    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()> {
        let mut state = self.state.lock();
        match entry {
            LedgerEntry::TaskSubmitted {
                job,
                task,
                tenant,
                worker,
                key,
                replay_of,
            } => state.add_task(job, task, tenant, worker, key, replay_of),
            LedgerEntry::TaskEnded(end) => state.end_task(end),
        }
        Ok(())
    }
}

impl LedgerState {
    fn find_job(&mut self, job: JobId) -> Option<&mut JobRecord> {
        self.jobs.iter_mut().find(|record| record.job == job)
    }

    fn add_task(
        &mut self,
        job: JobId,
        task: TaskId,
        tenant: Tenant,
        worker: String,
        key: Key,
        replay_of: Option<TaskId>,
    ) {
        if !self.submitted.insert(task) {
            return;
        }
        if let Some(original) = replay_of {
            self.replays.insert(task, original);
        }

        if let Some(record) = self.find_job(job) {
            record.open_tasks += 1;
            record.tasks += 1;
            return;
        }

        self.jobs.push(JobRecord {
            job,
            tenant,
            worker,
            key,
            open_tasks: 1,
            tasks: 1,
            failed: false,
            rows: BTreeMap::new(),
        });
    }

    fn end_task(&mut self, end: TaskEnd) {
        if !self.ended.insert(end.task) {
            return;
        }

        if let Some(record) = self.find_job(end.job) {
            record.open_tasks = record.open_tasks.saturating_sub(1);
            for (label, count) in &end.rows {
                *record.rows.entry(label).or_default() += count;
            }
            record.failed |= matches!(end.result, TaskResult::DeadLetter { .. });
        }

        if end.result == TaskResult::NoChange {
            return;
        }
        self.tasks.push(end);
    }
}

fn summarize_task(end: &TaskEnd, replay_of: Option<TaskId>) -> TaskSummary {
    let (error_class, error_message) = match &end.result {
        TaskResult::Done | TaskResult::NoChange => (None, None),
        TaskResult::DeadLetter { class, reason } => (Some(*class), Some(reason.clone())),
    };
    TaskSummary {
        task: end.task,
        replay_of,
        key: end.key.clone(),
        lane: end.lane.clone(),
        attempts: end.attempts,
        error_class,
        error_message,
    }
}

impl JobRecord {
    fn summarize(&self) -> JobSummary {
        let status = match (self.open_tasks, self.failed) {
            (0, false) => JobStatus::Done,
            (0, true) => JobStatus::Failed,
            _ => JobStatus::Running,
        };
        JobSummary::new(status, self.tasks, self.rows.clone())
    }
}
