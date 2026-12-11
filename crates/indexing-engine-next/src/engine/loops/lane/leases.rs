use std::sync::Arc;
use std::time::SystemTime;

use crate::api::Failure;
use crate::engine::Telemetry;
use crate::engine::schedule::time_until;
use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::queue::{InFlight, TaskMessage, WorkerKey};
use crate::ports::store::{DeleteOutcome, StoreKey, TypedStore, WriteOutcome};
use crate::protocol::lease::{Claim, Hold, HolderId, Lease, LeaseRules, Renewal};

pub(crate) enum Acquisition {
    Held(Hold),
    GivenBack,
}

pub(super) enum Extension {
    Extended,
    Lost,
}

pub(crate) struct Leases {
    store: TypedStore<WorkerKey, Lease>,
    clock: Arc<dyn Clock>,
    telemetry: Telemetry,
    holder: HolderId,
    rules: LeaseRules,
}

impl Leases {
    pub(crate) fn new(
        backend: &Backend,
        telemetry: Telemetry,
        holder: HolderId,
        rules: LeaseRules,
    ) -> Self {
        Self {
            store: backend.leases(),
            clock: Arc::clone(&backend.clock),
            telemetry,
            holder,
            rules,
        }
    }

    pub(crate) async fn acquire_or_give_back(
        &self,
        message: &TaskMessage,
        in_flight: &dyn InFlight,
    ) -> anyhow::Result<Acquisition> {
        let now = self.clock.now().await;
        let claim = Claim::new(self.holder.clone());
        match take_lease_if_free(&self.store, &self.rules, claim, &message.worker_key(), now)
            .await?
        {
            Some(hold) => {
                self.telemetry.record_task_step(message, "lease_acquired");
                Ok(Acquisition::Held(hold))
            }
            None => {
                let delay = self.rules.renew_every;
                if let Err(error) = in_flight.nack(delay).await {
                    let failure = Failure::new("nack_failed", error);
                    self.telemetry
                        .record_task_error(message, "port_call_failed", &failure, false);
                }
                self.telemetry.record_task_given_back(message);
                Ok(Acquisition::GivenBack)
            }
        }
    }

    pub(crate) async fn renew_while_running(
        &self,
        hold: &mut Hold,
        message: &TaskMessage,
        in_flight: &dyn InFlight,
        started_at: SystemTime,
    ) {
        let key = message.worker_key();
        let mut now = started_at;
        loop {
            let wait = time_until(hold.renew_at(), now);
            self.clock.sleep(wait).await;
            now = self.clock.now().await;
            match extend_lease_if_ours(&self.store, &self.rules, hold, &key, now).await {
                Ok(Extension::Extended) => {
                    if let Err(error) = in_flight.ack_progress().await {
                        let failure = Failure::new("ack_progress_failed", error);
                        self.telemetry.record_task_error(
                            message,
                            "port_call_failed",
                            &failure,
                            false,
                        );
                    }
                    self.telemetry.record_task_step(message, "renewed");
                }
                Ok(Extension::Lost) => {
                    self.telemetry.record_task_renewal_lost(message);
                    return;
                }
                Err(error) => {
                    let failure = Failure::new("lease_renewal_failed", error);
                    self.telemetry
                        .record_task_error(message, "renewal_failed", &failure, true);
                    return;
                }
            }
        }
    }

    pub(crate) async fn release(&self, hold: &Hold, key: &WorkerKey) -> anyhow::Result<bool> {
        let entry = self.store.read(key).await?;
        if !hold.still_holds(&entry) {
            return Ok(false);
        }
        let released = hold.build_release();
        let written = self
            .store
            .write(key, hold.seen_revision(), &released)
            .await?;
        Ok(matches!(written, WriteOutcome::Written(_)))
    }
}

pub(super) async fn take_lease_if_free<K: StoreKey>(
    store: &TypedStore<K, Lease>,
    rules: &LeaseRules,
    claim: Claim,
    key: &K,
    now: SystemTime,
) -> anyhow::Result<Option<Hold>> {
    let entry = store.read(key).await?;
    let Some(lease) = claim.lease_if_free(rules, &entry, now) else {
        return Ok(None);
    };
    let written = store
        .write(key, entry.revision, &Lease::Held(lease.clone()))
        .await?;
    let WriteOutcome::Written(written) = written else {
        return Ok(None);
    };
    Ok(Some(claim.into_hold(rules, &lease, written, now)))
}

pub(super) async fn extend_lease_if_ours<K: StoreKey>(
    store: &TypedStore<K, Lease>,
    rules: &LeaseRules,
    hold: &mut Hold,
    key: &K,
    now: SystemTime,
) -> anyhow::Result<Extension> {
    let entry = store.read(key).await?;
    let lease = match hold.build_renewal(rules, &entry, now) {
        Renewal::Extend(lease) => lease,
        Renewal::Lost => return Ok(Extension::Lost),
    };
    let written = store
        .write(key, hold.seen_revision(), &Lease::Held(lease.clone()))
        .await?;
    let WriteOutcome::Written(written) = written else {
        return Ok(Extension::Lost);
    };
    hold.record_renewal(rules, &lease, written, now);
    Ok(Extension::Extended)
}

pub(super) async fn delete_lease_if_ours<K: StoreKey>(
    store: &TypedStore<K, Lease>,
    hold: &Hold,
    key: &K,
) -> anyhow::Result<bool> {
    let entry = store.read(key).await?;
    if !hold.still_holds(&entry) {
        return Ok(false);
    }
    let deleted = store.delete(key, hold.seen_revision()).await?;
    Ok(matches!(deleted, DeleteOutcome::Deleted))
}
