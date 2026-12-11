use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::anyhow;
use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinSet;

use super::leases::{Extension, delete_lease_if_ours, extend_lease_if_ours, take_lease_if_free};
use crate::api::config::{ClusterPoolConfig, PoolConfig};
use crate::api::worker::{Permit, PoolAccess, TaskError};
use crate::engine::Telemetry;
use crate::engine::schedule::{elapsed_since, remaining_until, time_until};
use crate::ports::Backend;
use crate::ports::clock::Clock;
use crate::ports::store::{PoolPermitKey, TypedStore};
use crate::protocol::lease::{Claim, Hold, HolderId, Lease, LeaseRules};

const INITIAL_POLL_INTERVAL: Duration = Duration::from_millis(200);
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(2);
const SHARED_RENEW_RETRY: Duration = Duration::from_secs(1);

pub(super) struct Pools {
    registered: BTreeSet<&'static str>,
    sizes: BTreeMap<String, PoolConfig>,
    store: TypedStore<PoolPermitKey, Lease>,
    clock: Arc<dyn Clock>,
    telemetry: Telemetry,
    holder: HolderId,
    lease_rules: LeaseRules,
    semaphores: Mutex<HashMap<String, Arc<Semaphore>>>,
    keepers: Mutex<JoinSet<()>>,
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

struct SharedPermitKeeper {
    store: TypedStore<PoolPermitKey, Lease>,
    clock: Arc<dyn Clock>,
    telemetry: Telemetry,
    rules: LeaseRules,
    seat: ClaimedSeat,
    release: oneshot::Receiver<()>,
    on_permit_lost: Arc<Notify>,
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
        telemetry: Telemetry,
        holder: HolderId,
    ) -> Self {
        Self {
            registered,
            sizes,
            store: backend.pool_permits(),
            clock: Arc::clone(&backend.clock),
            telemetry,
            holder,
            lease_rules: backend.lease_rules,
            semaphores: Mutex::new(HashMap::new()),
            keepers: Mutex::new(JoinSet::new()),
            next_seat: AtomicU32::new(0),
        }
    }

    pub(super) fn for_task(self: &Arc<Self>, on_permit_lost: Arc<Notify>) -> Arc<dyn PoolAccess> {
        Arc::new(TaskPools {
            pools: Arc::clone(self),
            on_permit_lost,
        })
    }

    pub(super) async fn drain_releases(&self) {
        let mut keepers = std::mem::take(&mut *self.keepers.lock());
        if keepers.is_empty() {
            return;
        }
        tokio::select! {
            biased;
            () = async {
                while keepers.join_next().await.is_some() {}
            } => {}
            () = self.clock.sleep(self.lease_rules.ttl) => {
                keepers.abort_all();
            }
        }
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
        let mut poll_delay = INITIAL_POLL_INTERVAL;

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
                self.telemetry.record_pool_timed_out(&pool, waited);
                return Err(TaskError::defer(config.max_wait, "pool_wait"));
            };
            let jittered = spread_poll_delay(poll_delay, self.next_seat.load(Ordering::Relaxed));
            self.clock.sleep(jittered.min(remaining)).await;
            poll_delay = poll_delay.saturating_mul(2).min(MAX_POLL_INTERVAL);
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
            let claim = Claim::new(self.holder.clone());
            if let Some(hold) =
                take_lease_if_free(&self.store, &self.lease_rules, claim, &seat_key, now).await?
            {
                return Ok(Some(ClaimedSeat {
                    key: seat_key,
                    hold,
                }));
            }
        }
        Ok(None)
    }

    fn hold_local_permit(
        &self,
        pool: String,
        held: OwnedSemaphorePermit,
        waited: Duration,
    ) -> Permit {
        self.telemetry.record_pool_acquired(&pool, waited);
        let telemetry = self.telemetry.clone();
        Permit::from_release(move || {
            drop(held);
            telemetry.record_pool_released(&pool);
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
        self.telemetry.record_pool_acquired(&pool, waited);

        let (release_tx, release) = oneshot::channel();
        let keeper = SharedPermitKeeper {
            store: self.store.clone(),
            clock: Arc::clone(&self.clock),
            telemetry: self.telemetry.clone(),
            rules: self.lease_rules,
            seat,
            release,
            on_permit_lost,
        };
        let mut keepers = self.keepers.lock();
        while keepers.try_join_next().is_some() {}
        keepers.spawn(keeper.run(acquired_at));
        drop(keepers);

        let telemetry = self.telemetry.clone();
        Permit::from_release(move || {
            let _ = release_tx.send(());
            telemetry.record_pool_released(&pool);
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

fn spread_poll_delay(base: Duration, seed: u32) -> Duration {
    const FACTORS_PERCENT: [u32; 5] = [75, 90, 100, 110, 125];
    let percent = FACTORS_PERCENT[(seed as usize) % FACTORS_PERCENT.len()];
    (base * percent) / 100
}

impl SharedPermitKeeper {
    async fn run(mut self, mut now: SystemTime) {
        let mut next_renew = self.seat.hold.renew_at();
        loop {
            let wait = time_until(next_renew, now);
            tokio::select! {
                biased;
                _ = &mut self.release => break,
                () = self.clock.sleep(wait) => {}
            }
            now = self.clock.now().await;
            match self.renew(now).await {
                PermitRenewal::Extended => next_renew = self.seat.hold.renew_at(),
                PermitRenewal::RetryAt(at) => next_renew = at,
                PermitRenewal::Lost => {
                    if matches!(
                        self.release.try_recv(),
                        Err(oneshot::error::TryRecvError::Empty)
                    ) {
                        self.telemetry.record_pool_lost(&self.seat.key.pool);
                        self.on_permit_lost.notify_one();
                    }
                    return;
                }
            }
        }
        if let Err(error) = delete_lease_if_ours(&self.store, &self.seat.hold, &self.seat.key).await
        {
            orbit_log_fields::warn!(
                safe(POOL) = self.seat.key.pool.as_str(),
                safe(ERROR_TYPE) = "pool_permit_release_failed",
                expanded(ERROR_MESSAGE) = %error,
                "a shared pool permit release failed"
            );
        }
    }

    async fn renew(&mut self, now: SystemTime) -> PermitRenewal {
        match extend_lease_if_ours(
            &self.store,
            &self.rules,
            &mut self.seat.hold,
            &self.seat.key,
            now,
        )
        .await
        {
            Ok(Extension::Extended) => PermitRenewal::Extended,
            Ok(Extension::Lost) => PermitRenewal::Lost,
            Err(error) => {
                orbit_log_fields::warn!(
                    safe(POOL) = self.seat.key.pool.as_str(),
                    safe(ERROR_TYPE) = "pool_permit_renewal_failed",
                    expanded(ERROR_MESSAGE) = %error,
                    "a shared pool permit renewal failed"
                );
                if now >= self.seat.hold.expires_at() {
                    PermitRenewal::Lost
                } else {
                    PermitRenewal::RetryAt(now + SHARED_RENEW_RETRY)
                }
            }
        }
    }
}
