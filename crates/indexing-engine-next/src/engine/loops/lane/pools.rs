use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::anyhow;
use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};
use uuid::Uuid;

use crate::api::TaskId;
use crate::api::config::{ClusterPoolConfig, PoolConfig};
use crate::api::worker::{Permit, PoolAccess, TaskError};
use crate::engine::schedule::{elapsed_since, remaining_until, time_until};
use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::observer::{EngineEvent, Observer, PoolEvent, PoolStep};
use crate::ports::store::{PoolPermitKey, VersionedStore, WriteOutcome};
use crate::protocol::lease::{Claim, Hold, HolderId, Lease, LeaseRules, Renewal};

const SHARED_POLL_INTERVAL: Duration = Duration::from_millis(200);
const SHARED_RENEW_RETRY: Duration = Duration::from_secs(1);

pub(super) struct Pools {
    registered: BTreeSet<&'static str>,
    sizes: BTreeMap<String, PoolConfig>,
    store: Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    clock: Arc<dyn Clock>,
    observer: Arc<dyn Observer>,
    holder: HolderId,
    lease_rules: LeaseRules,
    semaphores: Mutex<HashMap<String, Arc<Semaphore>>>,
    next_seat: AtomicU32,
}

struct TaskPools {
    pools: Arc<Pools>,
    on_permit_lost: Arc<Notify>,
}

struct ClaimedSeat {
    key: PoolPermitKey,
    hold: Hold,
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
            next_seat: AtomicU32::new(0),
        }
    }

    pub(super) fn for_task(self: &Arc<Self>, on_permit_lost: Arc<Notify>) -> Arc<dyn PoolAccess> {
        Arc::new(TaskPools {
            pools: Arc::clone(self),
            on_permit_lost,
        })
    }

    async fn acquire_for_task(
        &self,
        name: String,
        key: Option<String>,
        on_permit_lost: Arc<Notify>,
    ) -> Result<Permit, TaskError> {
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
            PoolConfig::Local(limit) => self.acquire_local_permit(name, *limit).await,
            PoolConfig::Cluster(config) => {
                self.acquire_shared_permit(name, key, config, on_permit_lost)
                    .await
            }
        }
    }

    async fn acquire_local_permit(
        &self,
        pool: String,
        limit: NonZeroU32,
    ) -> Result<Permit, TaskError> {
        let started = self.clock.now().await;
        let semaphore = self.find_or_create_semaphore(pool.clone(), limit);
        let held = semaphore
            .acquire_owned()
            .await
            .map_err(TaskError::permanent)?;
        let waited = elapsed_since(started, self.clock.now().await);
        Ok(self.hold_local_permit(pool, held, waited))
    }

    async fn acquire_shared_permit(
        &self,
        pool: String,
        key: Option<String>,
        config: &ClusterPoolConfig,
        on_permit_lost: Arc<Notify>,
    ) -> Result<Permit, TaskError> {
        let seats = config.limit_for(key.as_deref());
        let started = self.clock.now().await;
        let deadline = started + config.max_wait;

        loop {
            let now = self.clock.now().await;
            if let Some(seat) = self.claim_free_seat(&pool, &key, seats, now).await? {
                return Ok(self.hold_shared_permit(
                    seat,
                    now,
                    elapsed_since(started, now),
                    on_permit_lost,
                ));
            }
            let now = self.clock.now().await;
            let Some(remaining) = remaining_until(deadline, now) else {
                let waited = elapsed_since(started, now);
                observe_pool_step(&self.observer, pool, PoolStep::TimedOut { waited });
                return Err(TaskError::defer(config.max_wait, "pool_wait"));
            };
            self.clock.sleep(SHARED_POLL_INTERVAL.min(remaining)).await;
        }
    }

    fn find_or_create_semaphore(&self, pool: String, limit: NonZeroU32) -> Arc<Semaphore> {
        let mut semaphores = self.semaphores.lock();
        let semaphore = semaphores
            .entry(pool)
            .or_insert_with(|| Arc::new(Semaphore::new(limit.get() as usize)));
        Arc::clone(semaphore)
    }

    async fn claim_free_seat(
        &self,
        pool: &str,
        key: &Option<String>,
        seats: u32,
        now: SystemTime,
    ) -> Result<Option<ClaimedSeat>, TaskError> {
        let start = self.next_seat.fetch_add(1, Ordering::Relaxed) % seats;
        for offset in 0..seats {
            let seat_key = PoolPermitKey {
                pool: pool.to_owned(),
                key: key.clone(),
                seat: (start + offset) % seats,
            };
            if let Some(hold) = self.try_claim_seat(&seat_key, now).await? {
                return Ok(Some(ClaimedSeat {
                    key: seat_key,
                    hold,
                }));
            }
        }
        Ok(None)
    }

    async fn try_claim_seat(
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

    fn hold_local_permit(
        &self,
        pool: String,
        held: OwnedSemaphorePermit,
        waited: Duration,
    ) -> Permit {
        observe_pool_step(&self.observer, pool.clone(), PoolStep::Acquired { waited });
        let observer = Arc::clone(&self.observer);
        Permit::with_release(held, move || {
            observe_pool_step(&observer, pool, PoolStep::Released);
        })
    }

    fn hold_shared_permit(
        &self,
        seat: ClaimedSeat,
        acquired_at: SystemTime,
        waited: Duration,
        on_permit_lost: Arc<Notify>,
    ) -> Permit {
        let pool = seat.key.pool.clone();
        observe_pool_step(&self.observer, pool.clone(), PoolStep::Acquired { waited });

        let (release_tx, release_rx) = oneshot::channel();
        tokio::spawn(keep_shared_permit(
            Arc::clone(&self.store),
            Arc::clone(&self.clock),
            self.lease_rules,
            seat,
            acquired_at,
            release_rx,
            on_permit_lost,
        ));

        let observer = Arc::clone(&self.observer);
        Permit::from_release(move || {
            let _ = release_tx.send(());
            observe_pool_step(&observer, pool, PoolStep::Released);
        })
    }
}

#[async_trait]
impl PoolAccess for TaskPools {
    async fn acquire(&self, name: String, key: Option<String>) -> Result<Permit, TaskError> {
        self.pools
            .acquire_for_task(name, key, Arc::clone(&self.on_permit_lost))
            .await
    }
}

fn observe_pool_step(observer: &Arc<dyn Observer>, pool: String, step: PoolStep) {
    observer.observe(&EngineEvent::Pool(PoolEvent { pool, step }));
}

async fn keep_shared_permit(
    store: Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    clock: Arc<dyn Clock>,
    rules: LeaseRules,
    mut seat: ClaimedSeat,
    mut now: SystemTime,
    mut release: oneshot::Receiver<()>,
    on_permit_lost: Arc<Notify>,
) {
    let mut next_renew = seat.hold.renew_at();
    loop {
        let wait = time_until(next_renew, now);
        tokio::select! {
            biased;
            _ = &mut release => break,
            () = clock.sleep(wait) => {}
        }
        now = clock.now().await;
        match renew_shared_permit(&store, &rules, &mut seat, now).await {
            PermitRenewal::Extended => next_renew = seat.hold.renew_at(),
            PermitRenewal::RetryAt(at) => next_renew = at,
            PermitRenewal::Lost => {
                if matches!(release.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
                    on_permit_lost.notify_one();
                }
                return;
            }
        }
    }
    if let Err(error) = release_shared_permit(&store, &seat).await {
        orbit_log_fields::warn!(
            safe(POOL) = seat.key.pool.as_str(),
            safe(ERROR_TYPE) = "pool_permit_release_failed",
            expanded(ERROR_MESSAGE) = %error,
            "a shared pool permit release failed"
        );
    }
}

async fn renew_shared_permit(
    store: &Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    rules: &LeaseRules,
    seat: &mut ClaimedSeat,
    now: SystemTime,
) -> PermitRenewal {
    match extend_shared_permit(store, rules, seat, now).await {
        Ok(true) => PermitRenewal::Extended,
        Ok(false) => {
            orbit_log_fields::warn!(
                safe(POOL) = seat.key.pool.as_str(),
                "a shared pool permit lost its lease during renewal"
            );
            PermitRenewal::Lost
        }
        Err(error) => {
            orbit_log_fields::warn!(
                safe(POOL) = seat.key.pool.as_str(),
                safe(ERROR_TYPE) = "pool_permit_renewal_failed",
                expanded(ERROR_MESSAGE) = %error,
                "a shared pool permit renewal failed"
            );
            if now >= seat.hold.expires_at() {
                PermitRenewal::Lost
            } else {
                PermitRenewal::RetryAt(now + SHARED_RENEW_RETRY)
            }
        }
    }
}

async fn extend_shared_permit(
    store: &Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    rules: &LeaseRules,
    seat: &mut ClaimedSeat,
    now: SystemTime,
) -> anyhow::Result<bool> {
    let entry = store.read(&seat.key).await?;
    let lease = match seat.hold.build_renewal(rules, &entry, now) {
        Renewal::Extend(lease) => lease,
        Renewal::Lost => return Ok(false),
    };
    let written = store
        .write(
            &seat.key,
            seat.hold.seen_revision(),
            &Lease::Held(lease.clone()),
        )
        .await?;
    let WriteOutcome::Written(written) = written else {
        return Ok(false);
    };
    seat.hold.record_renewal(rules, &lease, written, now);
    Ok(true)
}

async fn release_shared_permit(
    store: &Arc<dyn VersionedStore<PoolPermitKey, Lease>>,
    seat: &ClaimedSeat,
) -> anyhow::Result<()> {
    let entry = store.read(&seat.key).await?;
    if !seat.hold.still_holds(&entry) {
        return Ok(());
    }
    let released = seat.hold.build_release();
    let _ = store
        .write(&seat.key, seat.hold.seen_revision(), &released)
        .await?;
    Ok(())
}
