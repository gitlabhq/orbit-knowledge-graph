use std::collections::BTreeMap;

use crate::ledger::{JobStatus, JobSummary};
use crate::payload::{Key, Tenant};
use crate::planner::{PlannedTask, Planner};
use crate::trigger::Fired;
use crate::worker::Worker;

use super::Testkit;

const MAX_SWEEP_PAGES: usize = 1_000;
const CONFORMANCE_TAG: &str = "conformance";

impl Testkit {
    pub async fn check_conformance<P: Planner, W: Worker>(&self, sample: Fired) {
        let tasks = self.plan_tasks_of::<P, W>(sample).await;
        if tasks.is_empty() {
            panic!(
                "the planner {} submits no {} task for the sample",
                P::NAME,
                W::NAME
            );
        }

        for task in &tasks {
            check_input_round_trips::<W>(task);
        }
        for (tenant, keys) in group_keys_by_tenant(&tasks) {
            self.check_manual_request::<P, W>(&tenant, &keys).await;
            self.check_rerun::<P, W>(&tenant, &keys).await;
        }
        self.check_sweep::<P>().await;
    }

    async fn plan_tasks_of<P: Planner, W: Worker>(&self, fired: Fired) -> Vec<PlannedTask> {
        let planner = self.get_or_start_pod().find_planner(P::NAME);
        let plan = match planner.plan(fired).await {
            Ok(plan) => plan,
            Err(error) => panic!("the planner {} failed: {error}", P::NAME),
        };
        let mut tasks = plan.tasks;
        tasks.retain(|task| task.input.worker == W::NAME);
        tasks
    }

    async fn check_manual_request<P: Planner, W: Worker>(&self, tenant: &Tenant, keys: &[Key]) {
        let manual = Fired::Manual {
            tenant: tenant.clone(),
            keys: keys.to_vec(),
        };
        let replanned = self.plan_tasks_of::<P, W>(manual).await;
        for key in keys {
            if !replanned.iter().any(|task| &task.input.key == key) {
                panic!(
                    "the planner {} does not resubmit {key} for a manual request",
                    P::NAME
                );
            }
        }
    }

    async fn check_rerun<P: Planner, W: Worker>(&self, tenant: &Tenant, keys: &[Key]) {
        let first = self.run_manual_request::<P, W>(tenant, keys).await;
        let second = self.run_manual_request::<P, W>(tenant, keys).await;

        for ((key, first), (_, second)) in first.iter().zip(&second) {
            let no_change = JobSummary::new(JobStatus::Done, second.count_tasks(), BTreeMap::new());
            if second != first && *second != no_change {
                panic!(
                    "a rerun of {} for {key} gives other rows: {first:?} then {second:?}",
                    W::NAME
                );
            }
        }
    }

    async fn run_manual_request<P: Planner, W: Worker>(
        &self,
        tenant: &Tenant,
        keys: &[Key],
    ) -> Vec<(Key, JobSummary)> {
        let manual = Fired::Manual {
            tenant: tenant.clone(),
            keys: keys.to_vec(),
        };
        self.fire::<P>(manual).await;
        self.run_until_idle().await;

        let mut jobs = Vec::new();
        for key in keys {
            match self.last_job::<W>(tenant, key) {
                Some(job) if job.is_done() => jobs.push((key.clone(), job)),
                Some(job) => panic!("the run of {} for {key} did not finish: {job:?}", W::NAME),
                None => panic!("the manual request for {key} ran no {} task", W::NAME),
            }
        }
        jobs
    }

    async fn check_sweep<P: Planner>(&self) {
        let planner = self.get_or_start_pod().find_planner(P::NAME);
        let mut cursor = None;
        for _ in 0..MAX_SWEEP_PAGES {
            let sweep = Fired::Sweep {
                cursor,
                tag: CONFORMANCE_TAG.to_owned(),
            };
            cursor = match planner.plan(sweep).await {
                Ok(plan) => plan.next_page,
                Err(error) => panic!("the planner {} fails a sweep: {error}", P::NAME),
            };
            if cursor.is_none() {
                return;
            }
        }
        panic!(
            "the planner {} never ends a sweep after {MAX_SWEEP_PAGES} pages",
            P::NAME
        );
    }
}

fn check_input_round_trips<W: Worker>(task: &PlannedTask) {
    let decoded: W::Input = match serde_json::from_slice(&task.input.bytes) {
        Ok(decoded) => decoded,
        Err(error) => panic!("an input of {} does not decode: {error}", W::NAME),
    };
    let encoded = match serde_json::to_vec(&decoded) {
        Ok(encoded) => encoded,
        Err(error) => panic!("an input of {} does not encode: {error}", W::NAME),
    };
    if read_json(&encoded) != read_json(&task.input.bytes) {
        panic!(
            "an input of {} changes when it round-trips through JSON: {} then {}",
            W::NAME,
            String::from_utf8_lossy(&task.input.bytes),
            String::from_utf8_lossy(&encoded)
        );
    }

    let key = W::key(&decoded);
    if key != task.input.key {
        panic!(
            "the key of {} changes when its input round-trips: {} then {key}",
            W::NAME,
            task.input.key
        );
    }
}

fn group_keys_by_tenant(tasks: &[PlannedTask]) -> BTreeMap<Tenant, Vec<Key>> {
    let mut keys: BTreeMap<Tenant, Vec<Key>> = BTreeMap::new();
    for task in tasks {
        let tenant_keys = keys.entry(task.tenant.clone()).or_default();
        if !tenant_keys.contains(&task.input.key) {
            tenant_keys.push(task.input.key.clone());
        }
    }
    keys
}

fn read_json(bytes: &[u8]) -> Option<serde_json::Value> {
    serde_json::from_slice(bytes).ok()
}
