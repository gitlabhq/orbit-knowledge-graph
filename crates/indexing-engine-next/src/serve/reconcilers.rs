use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::anyhow;
use async_trait::async_trait;
use tokio::sync::watch;

use crate::builder::{Engine, ReconcilerEntry};
use crate::event::{EngineEvent, Failure, ReconcileEvent, ReconcileStep};
use crate::ledger::JobSummary;
use crate::payload::{Key, Tenant};
use crate::reconciler::{ReconcileContext, ReconcileHost, TICK_LIMIT};
use crate::trigger::{Fired, TimerKey};

use super::timers::{find_current_tick, find_next_tick};
use super::wait_for_stop;

impl Engine {
    pub(super) async fn serve_reconcilers(&self, stop: watch::Receiver<bool>) {
        let loops = self
            .registry
            .list_reconcilers()
            .map(|entry| self.serve_reconciler(entry, stop.clone()));
        futures::future::join_all(loops).await;
    }

    async fn fire_named_planner(&self, name: &str, fired: Fired) -> anyhow::Result<Option<String>> {
        let Some(planner) = self.registry.find_planner(name) else {
            return Err(anyhow!("no module registered the planner {name}"));
        };
        self.fire_planner(planner.as_ref(), fired)
            .await
            .map_err(|error| anyhow!("{error}"))
    }

    async fn serve_reconciler(&self, entry: &ReconcilerEntry, mut stop: watch::Receiver<bool>) {
        let key = TimerKey::Reconciler {
            reconciler: entry.name.to_owned(),
        };
        let started = self.backend.clock.now().await;
        let (mut tick_at_millis, mut wait) = find_start_tick(started, entry.every);
        while !*stop.borrow() {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut stop) => break,
                () = self.backend.clock.sleep(wait) => {}
            }
            match self.claim_tick(&key, tick_at_millis).await {
                Ok(true) => self.reconcile_once(entry).await,
                Ok(false) => {}
                Err(error) => {
                    let failure = Failure::new("reconcile_claim_failed", error);
                    self.observe_reconcile(entry, ReconcileStep::ClaimFailed(failure))
                        .await;
                }
            }
            let now = self.backend.clock.now().await;
            (tick_at_millis, wait) = find_next_tick(now, entry.every);
        }
    }

    async fn reconcile_once(&self, entry: &ReconcilerEntry) {
        let ctx = ReconcileContext::new(Arc::new(self.clone()));
        let step = tokio::select! {
            reconciled = entry.reconciler.reconcile(&ctx) => match reconciled {
                Ok(()) => return,
                Err(error) => ReconcileStep::Failed(Failure::new("reconcile_failed", error)),
            },
            () = self.backend.clock.sleep(TICK_LIMIT) => ReconcileStep::TimedOut { limit: TICK_LIMIT },
        };
        self.observe_reconcile(entry, step).await;
    }

    async fn observe_reconcile(&self, entry: &ReconcilerEntry, step: ReconcileStep) {
        let event = ReconcileEvent {
            at: self.backend.clock.now().await,
            reconciler: entry.name,
            step,
        };
        self.observer.observe(&EngineEvent::Reconcile(event));
    }
}

#[async_trait]
impl ReconcileHost for Engine {
    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &'static str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        self.ledger.last_job(tenant, worker, key).await
    }

    async fn replan(
        &self,
        planner: &'static str,
        tenant: &Tenant,
        keys: Vec<Key>,
    ) -> anyhow::Result<()> {
        let manual = Fired::Manual {
            tenant: tenant.clone(),
            keys,
        };
        self.fire_named_planner(planner, manual).await?;
        Ok(())
    }

    async fn campaign(&self, planner: &'static str, tag: &str) -> anyhow::Result<()> {
        let mut cursor = None;
        loop {
            let sweep = Fired::Sweep {
                cursor,
                tag: tag.to_owned(),
            };
            cursor = self.fire_named_planner(planner, sweep).await?;
            if cursor.is_none() {
                return Ok(());
            }
        }
    }
}

fn find_start_tick(now: SystemTime, every: Duration) -> (u64, Duration) {
    let (next_tick_at_millis, wait) = find_next_tick(now, every);
    if wait < TICK_LIMIT {
        return (next_tick_at_millis, wait);
    }
    (find_current_tick(now, every), Duration::ZERO)
}
