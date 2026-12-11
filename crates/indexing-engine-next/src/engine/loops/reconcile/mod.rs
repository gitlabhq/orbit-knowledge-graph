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
use crate::engine::{Engine, ReconcilerEntry, describe_panic};
use crate::ports::observer::{
    EngineEvent, ReconcileEvent, ReconcileStep, TriggerKind, TriggerStep,
};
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
                observe_reconcile(engine, entry, ReconcileStep::ClaimFailed(failure)).await;
            }
        }
    }
}

async fn reconcile_once(engine: &Engine, entry: &ReconcilerEntry) {
    let started = engine.backend.clock.now().await;
    let ctx = ReconcileContext::new(Arc::new(engine.clone()));
    let span = orbit_log_fields::info_span!("engine.reconcile", safe(TASK) = entry.name);
    let step = tokio::select! {
        reconciled = AssertUnwindSafe(entry.reconciler.reconcile(&ctx))
            .catch_unwind()
            .instrument(span) => match reconciled
        {
            Ok(Ok(())) => {
                let now = engine.backend.clock.now().await;
                ReconcileStep::Completed {
                    duration: elapsed_since(started, now),
                }
            }
            Ok(Err(error)) => ReconcileStep::Failed(Failure::new("reconcile_failed", error)),
            Err(payload) => ReconcileStep::Failed(Failure::new(
                "reconcile_panicked",
                describe_panic(payload),
            )),
        },
        () = engine.backend.clock.sleep(TICK_LIMIT) => ReconcileStep::TimedOut { limit: TICK_LIMIT },
    };
    observe_reconcile(engine, entry, step).await;
}

async fn observe_reconcile(engine: &Engine, entry: &ReconcilerEntry, step: ReconcileStep) {
    let event = ReconcileEvent {
        at: engine.backend.clock.now().await,
        reconciler: entry.name,
        step,
    };
    engine.observer.observe(&EngineEvent::Reconcile(event));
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
    let started = engine.backend.clock.now().await;
    match engine
        .fire_planner(name, planner.as_ref(), fired, kind)
        .await
    {
        Ok(report) => {
            engine
                .observe_planned(name, kind, started, report.tasks, 0)
                .await;
            Ok(report.next_page)
        }
        Err(error) => {
            let failed = TriggerStep::PlanFailed {
                kind,
                failure: Failure::new("plan_failed", &error),
                retry_after: None,
            };
            engine.observe_trigger_step(name, failed).await;
            Err(anyhow!("{error}"))
        }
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
