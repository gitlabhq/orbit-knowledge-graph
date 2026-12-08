use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::anyhow;
use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::{Semaphore, oneshot};
use uuid::Uuid;

use crate::api::TaskId;
use crate::api::config::{ClusterPoolConfig, PoolConfig};
use crate::api::worker::{Permit, PoolAccess, TaskError};
use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::observer::{EngineEvent, Observer, PoolEvent, PoolStep};
use crate::ports::store::{PoolPermitKey, VersionedStore, WriteOutcome};
use crate::protocol::lease::{Claim, Hold, HolderId, Lease, LeaseRules, Renewal};

const CLUSTER_POLL_INTERVAL: Duration = Duration::from_millis(200);
const CLUSTER_RENEW_RETRY: Duration = Duration::from_secs(1);

pub(super) struct Pools {
    registered: BTreeSet<&'static str>,
    sizes: BTreeMap<String, PoolConfig>,
    store: Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    clock: Arc<dyn Clock>,
    observer: Arc<dyn Observer>,
    holder: HolderId,
    lease_rules: LeaseRules,
    semaphores: Mutex<HashMap<String, Arc<Semaphore>>>,
    next_slot: AtomicU32,
}

enum PermitRenewal {
    Extended,
    RetryAt(SystemTime),
    Lost,
}

impl Pools {
    pub(super) fn new(
        registered: BTreeSet<&'static str>,
        sizes: BTreeMap<String, PoolConfig>,
        backend: &Backend,
        observer: Arc<dyn Observer>,
        holder: HolderId,
    ) -> Self {
        Self {
            registered,
            sizes,
            store: Arc::clone(&backend.pool_permits),
            clock: Arc::clone(&backend.clock),
            observer,
            holder,
            lease_rules: backend.lease_rules,
            semaphores: Mutex::new(HashMap::new()),
            next_slot: AtomicU32::new(0),
        }
    }

    fn find_or_create_semaphore(&self, name: String, limit: NonZeroU32) -> Arc<Semaphore> {
        let mut semaphores = self.semaphores.lock();
        let semaphore = semaphores
            .entry(name)
            .or_insert_with(|| Arc::new(Semaphore::new(limit.get() as usize)));
        Arc::clone(semaphore)
    }

    async fn acquire_local(&self, name: String, limit: NonZeroU32) -> Result<Permit, TaskError> {
        let started = self.clock.now().await;
        let semaphore = self.find_or_create_semaphore(name.clone(), limit);
        let held = semaphore
            .acquire_owned()
            .await
            .map_err(TaskError::permanent)?;
        let waited = self
            .clock
            .now()
            .await
            .duration_since(started)
            .unwrap_or_default();
        Ok(self.observe_local_permit(name, held, waited))
    }

    async fn acquire_cluster(
        &self,
        name: String,
        key: Option<String>,
        cluster: &ClusterPoolConfig,
    ) -> Result<Permit, TaskError> {
        let limit = if key.is_some() {
            cluster.per_key.get()
        } else {
            cluster.unknown_key.get()
        };
        let started = self.clock.now().await;
        loop {
            let now = self.clock.now().await;
            if let Some((permit_key, hold)) =
                self.try_claim_any_slot(&name, &key, limit, now).await?
            {
                let waited = now.duration_since(started).unwrap_or_default();
                return Ok(self.spawn_cluster_permit(permit_key, hold, now, waited));
            }
            let now = self.clock.now().await;
            let waited = now.duration_since(started).unwrap_or_default();
            if waited >= cluster.max_wait {
                let timed_out = PoolEvent {
                    pool: name,
                    step: PoolStep::TimedOut { waited },
                };
                self.observer.observe(&EngineEvent::Pool(timed_out));
                return Err(TaskError::defer(cluster.max_wait, "pool_wait"));
            }
            let remaining = cluster.max_wait.saturating_sub(waited);
            self.clock.sleep(CLUSTER_POLL_INTERVAL.min(remaining)).await;
        }
    }

    async fn try_claim_any_slot(
        &self,
        pool: &str,
        key: &Option<String>,
        limit: u32,
        now: SystemTime,
    ) -> Result<Option<(PoolPermitKey, Hold)>, TaskError> {
        let start = self.next_slot.fetch_add(1, Ordering::Relaxed) % limit;
        for offset in 0..limit {
            let permit_key = PoolPermitKey {
                pool: pool.to_owned(),
                key: key.clone(),
                slot: (start + offset) % limit,
            };
            if let Some(hold) = self.try_claim_slot(&permit_key, now).await? {
                return Ok(Some((permit_key, hold)));
            }
        }
        Ok(None)
    }

    async fn try_claim_slot(
        &self,
        key: &PoolPermitKey,
        now: SystemTime,
    ) -> anyhow::Result<Option<Hold>> {
        let entry = self.store.read(key).await?;
        let claim = Claim::new(self.holder.clone(), TaskId::new(Uuid::now_v7()));
        let Some(lease) = claim.lease_if_free(&self.lease_rules, &entry, now) else {
            return Ok(None);
        };
        let written = self
            .store
            .write(key, entry.revision, &Lease::Held(lease.clone()))
            .await?;
        let WriteOutcome::Written(written) = written else {
            return Ok(None);
        };
        Ok(Some(claim.into_hold(
            &self.lease_rules,
            &lease,
            written,
            now,
        )))
    }

    fn observe_local_permit(
        &self,
        pool: String,
        held: tokio::sync::OwnedSemaphorePermit,
        waited: Duration,
    ) -> Permit {
        let acquired = PoolEvent {
            pool: pool.clone(),
            step: PoolStep::Acquired { waited },
        };
        self.observer.observe(&EngineEvent::Pool(acquired));
        let observer = Arc::clone(&self.observer);
        Permit::with_release(held, move || {
            let released = PoolEvent {
                pool,
                step: PoolStep::Released,
            };
            observer.observe(&EngineEvent::Pool(released));
        })
    }

    fn spawn_cluster_permit(
        &self,
        key: PoolPermitKey,
        hold: Hold,
        acquired_at: SystemTime,
        waited: Duration,
    ) -> Permit {
        let pool = key.pool.clone();
        let acquired = PoolEvent {
            pool: pool.clone(),
            step: PoolStep::Acquired { waited },
        };
        self.observer.observe(&EngineEvent::Pool(acquired));

        let (release_tx, release_rx) = oneshot::channel();
        tokio::spawn(keep_cluster_permit(
            Arc::clone(&self.store),
            Arc::clone(&self.clock),
            self.lease_rules,
            key,
            hold,
            acquired_at,
            release_rx,
        ));

        let observer = Arc::clone(&self.observer);
        Permit::from_release(move || {
            let _ = release_tx.send(());
            let released = PoolEvent {
                pool,
                step: PoolStep::Released,
            };
            observer.observe(&EngineEvent::Pool(released));
        })
    }
}

#[async_trait]
impl PoolAccess for Pools {
    async fn acquire(&self, name: String, key: Option<String>) -> Result<Permit, TaskError> {
        if !self.registered.contains(name.as_str()) {
            return Err(TaskError::permanent(anyhow!(
                "no module registered the pool {name}"
            )));
        }
        let Some(size) = self.sizes.get(&name) else {
            return Err(TaskError::permanent(anyhow!(
                "the config gives no size to the pool {name}"
            )));
        };
        match size {
            PoolConfig::Local(limit) => self.acquire_local(name, *limit).await,
            PoolConfig::Cluster(cluster) => self.acquire_cluster(name, key, cluster).await,
        }
    }
}

async fn keep_cluster_permit(
    store: Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    clock: Arc<dyn Clock>,
    rules: LeaseRules,
    key: PoolPermitKey,
    mut hold: Hold,
    mut now: SystemTime,
    mut release: oneshot::Receiver<()>,
) {
    let mut next_renew = hold.renew_at();
    loop {
        let wait = next_renew.duration_since(now).unwrap_or_default();
        tokio::select! {
            biased;
            _ = &mut release => break,
            () = clock.sleep(wait) => {}
        }
        now = clock.now().await;
        match renew_cluster_permit(&store, &rules, &key, &mut hold, now).await {
            PermitRenewal::Extended => next_renew = hold.renew_at(),
            PermitRenewal::RetryAt(at) => next_renew = at,
            PermitRenewal::Lost => return,
        }
    }
    if let Err(error) = release_cluster_permit(&store, &key, &hold).await {
        orbit_log_fields::warn!(
            safe(POOL) = key.pool.as_str(),
            safe(ERROR_TYPE) = "pool_permit_release_failed",
            expanded(ERROR_MESSAGE) = %error,
            "a cluster pool permit release failed"
        );
    }
}

async fn renew_cluster_permit(
    store: &Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    rules: &LeaseRules,
    key: &PoolPermitKey,
    hold: &mut Hold,
    now: SystemTime,
) -> PermitRenewal {
    match extend_cluster_permit(store, rules, key, hold, now).await {
        Ok(true) => PermitRenewal::Extended,
        Ok(false) => {
            orbit_log_fields::warn!(
                safe(POOL) = key.pool.as_str(),
                "a cluster pool permit lost its lease during renewal"
            );
            PermitRenewal::Lost
        }
        Err(error) => {
            orbit_log_fields::warn!(
                safe(POOL) = key.pool.as_str(),
                safe(ERROR_TYPE) = "pool_permit_renewal_failed",
                expanded(ERROR_MESSAGE) = %error,
                "a cluster pool permit renewal failed"
            );
            if now >= hold.expires_at() {
                PermitRenewal::Lost
            } else {
                PermitRenewal::RetryAt(now + CLUSTER_RENEW_RETRY)
            }
        }
    }
}

async fn extend_cluster_permit(
    store: &Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    rules: &LeaseRules,
    key: &PoolPermitKey,
    hold: &mut Hold,
    now: SystemTime,
) -> anyhow::Result<bool> {
    let entry = store.read(key).await?;
    let lease = match hold.build_renewal(rules, &entry, now) {
        Renewal::Extend(lease) => lease,
        Renewal::Lost => return Ok(false),
    };
    let written = store
        .write(key, hold.seen_revision(), &Lease::Held(lease.clone()))
        .await?;
    let WriteOutcome::Written(written) = written else {
        return Ok(false);
    };
    hold.record_renewal(rules, &lease, written, now);
    Ok(true)
}

async fn release_cluster_permit(
    store: &Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    key: &PoolPermitKey,
    hold: &Hold,
) -> anyhow::Result<()> {
    let entry = store.read(key).await?;
    if !hold.still_holds(&entry) {
        return Ok(());
    }
    let released = hold.build_release();
    let _ = store.write(key, hold.seen_revision(), &released).await?;
    Ok(())
}
