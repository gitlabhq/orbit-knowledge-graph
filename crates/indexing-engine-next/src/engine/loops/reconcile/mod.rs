use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use anyhow::anyhow;
use async_trait::async_trait;
use futures::FutureExt;
use tokio::sync::watch;
use tracing::Instrument;

use crate::api::Failure;
use crate::api::payload::{Key, Tenant};
use crate::api::reconciler::{JobSummary, ReconcileContext, ReconcileHost, TICK_LIMIT};
use crate::api::trigger::Fired;
use crate::engine::schedule::{Schedule, Tick, elapsed_since};
use crate::engine::{Engine, ReconcileFailure, ReconcilerEntry, TriggerKind, describe_panic};
use crate::ports::store::TimerKey;

pub(super) async fn serve_reconcilers(engine: &Engine, stop: watch::Receiver<bool>) {
    let loops = engine
        .registry
        .list_reconcilers()
        .map(|entry| serve_reconciler(engine, entry, stop.clone()));
    futures::future::join_all(loops).await;
}

async fn serve_reconciler(
    engine: &Engine,
    entry: &ReconcilerEntry,
    mut stop: watch::Receiver<bool>,
) {
    let key = TimerKey::Reconciler {
        reconciler: entry.name.to_owned(),
    };
    let mut schedule = Schedule::from_now_if_fits(key, entry.every, TICK_LIMIT);
    while let Some(tick) = schedule.wait_for_tick(&engine.backend, &mut stop).await {
        match tick {
            Tick::Claimed => reconcile_once(engine, entry).await,
            Tick::ClaimFailed(error) => {
                let failure = Failure::new("reconcile_claim_failed", error);
                engine.telemetry.record_reconcile_failed(
                    entry.name,
                    ReconcileFailure::ClaimFailed,
                    &failure,
                );
            }
        }
    }
}

async fn reconcile_once(engine: &Engine, entry: &ReconcilerEntry) {
    let started = engine.backend.clock.now().await;
    let ctx = ReconcileContext::new(Arc::new(engine.clone()));
    let span = orbit_log_fields::info_span!("engine.reconcile", safe(TASK) = entry.name);
    tokio::select! {
        reconciled = AssertUnwindSafe(entry.reconciler.reconcile(&ctx))
            .catch_unwind()
            .instrument(span) => {
            match reconciled {
                Ok(Ok(())) => {
                    let now = engine.backend.clock.now().await;
                    engine
                        .telemetry
                        .record_reconcile_completed(entry.name, elapsed_since(started, now));
                }
                Ok(Err(error)) => {
                    let failure = Failure::new("reconcile_failed", error);
                    engine.telemetry.record_reconcile_failed(
                        entry.name,
                        ReconcileFailure::Failed,
                        &failure,
                    );
                }
                Err(payload) => {
                    let failure = Failure::new("reconcile_panicked", describe_panic(payload));
                    engine.telemetry.record_reconcile_failed(
                        entry.name,
                        ReconcileFailure::Failed,
                        &failure,
                    );
                }
            }
        }
        () = engine.backend.clock.sleep(TICK_LIMIT) => {
            engine
                .telemetry
                .record_reconcile_timed_out(entry.name, TICK_LIMIT);
        }
    }
}

async fn fire_named_planner(
    engine: &Engine,
    name: &'static str,
    fired: Fired,
    kind: TriggerKind,
) -> anyhow::Result<Option<String>> {
    let Some(planner) = engine.registry.find_planner(name) else {
        return Err(anyhow!("no module registered the planner {name}"));
    };
    let report = engine
        .fire_and_record_planner(name, planner.as_ref(), fired, kind, None)
        .await
        .map_err(|error| anyhow!("{error}"))?;
    Ok(report.next_page)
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
        fire_named_planner(self, planner, manual, TriggerKind::Manual).await?;
        Ok(())
    }

    async fn campaign(&self, planner: &'static str, tag: &str) -> anyhow::Result<()> {
        let mut cursor = None;
        loop {
            let sweep = Fired::Sweep {
                cursor,
                tag: tag.to_owned(),
            };
            cursor = fire_named_planner(self, planner, sweep, TriggerKind::Sweep).await?;
            if cursor.is_none() {
                return Ok(());
            }
        }
    }
}
