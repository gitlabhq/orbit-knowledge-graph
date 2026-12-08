use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroU32;
use std::sync::Arc;

use anyhow::anyhow;
use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Semaphore;

use crate::api::config::PoolConfig;
use crate::api::worker::{Permit, PoolAccess, TaskError};
use crate::ports::clock::Clock;
use crate::ports::observer::{EngineEvent, Observer, PoolEvent, PoolStep};

pub(super) struct Pools {
    registered: BTreeSet<&'static str>,
    sizes: BTreeMap<String, PoolConfig>,
    clock: Arc<dyn Clock>,
    observer: Arc<dyn Observer>,
    semaphores: Mutex<HashMap<PoolSlot, Arc<Semaphore>>>,
}

#[derive(PartialEq, Eq, Hash)]
struct PoolSlot {
    pool: String,
    key: Option<String>,
}

impl Pools {
    pub(super) fn new(
        registered: BTreeSet<&'static str>,
        sizes: BTreeMap<String, PoolConfig>,
        clock: Arc<dyn Clock>,
        observer: Arc<dyn Observer>,
    ) -> Self {
        Self {
            registered,
            sizes,
            clock,
            observer,
            semaphores: Mutex::new(HashMap::new()),
        }
    }

    fn find_or_create_semaphore(
        &self,
        name: String,
        key: Option<String>,
        limit: NonZeroU32,
    ) -> Arc<Semaphore> {
        let mut semaphores = self.semaphores.lock();
        let semaphore = semaphores
            .entry(PoolSlot { pool: name, key })
            .or_insert_with(|| Arc::new(Semaphore::new(limit.get() as usize)));
        Arc::clone(semaphore)
    }

    fn observe_pool_permit(
        &self,
        pool: String,
        held: tokio::sync::OwnedSemaphorePermit,
        waited: std::time::Duration,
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
        let started = self.clock.now().await;
        let held = match size {
            PoolConfig::Local(limit) => {
                let semaphore = self.find_or_create_semaphore(name.clone(), None, *limit);
                semaphore
                    .acquire_owned()
                    .await
                    .map_err(TaskError::permanent)?
            }
            PoolConfig::Cluster(cluster) => {
                let limit = if key.is_some() {
                    cluster.per_key
                } else {
                    cluster.unknown_key
                };
                let semaphore = self.find_or_create_semaphore(name.clone(), key, limit);
                tokio::select! {
                    biased;
                    held = semaphore.acquire_owned() => held.map_err(TaskError::permanent)?,
                    () = self.clock.sleep(cluster.max_wait) => {
                        let waited = self
                            .clock
                            .now()
                            .await
                            .duration_since(started)
                            .unwrap_or_default();
                        let timed_out = PoolEvent {
                            pool: name,
                            step: PoolStep::TimedOut { waited },
                        };
                        self.observer.observe(&EngineEvent::Pool(timed_out));
                        return Err(TaskError::defer(cluster.max_wait, "pool_wait"));
                    }
                }
            }
        };
        let waited = self
            .clock
            .now()
            .await
            .duration_since(started)
            .unwrap_or_default();
        Ok(self.observe_pool_permit(name, held, waited))
    }
}
