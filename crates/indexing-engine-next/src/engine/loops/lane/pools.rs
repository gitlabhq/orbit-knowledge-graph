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

pub(super) struct Pools {
    registered: BTreeSet<&'static str>,
    sizes: BTreeMap<String, PoolConfig>,
    clock: Arc<dyn Clock>,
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
    ) -> Self {
        Self {
            registered,
            sizes,
            clock,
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
            PoolConfig::Local(limit) => {
                let semaphore = self.find_or_create_semaphore(name, None, *limit);
                let held = semaphore
                    .acquire_owned()
                    .await
                    .map_err(TaskError::permanent)?;
                Ok(Permit::new(held))
            }
            PoolConfig::Cluster(cluster) => {
                let limit = if key.is_some() {
                    cluster.per_key
                } else {
                    cluster.unknown_key
                };
                let semaphore = self.find_or_create_semaphore(name, key, limit);
                tokio::select! {
                    biased;
                    held = semaphore.acquire_owned() => Ok(Permit::new(
                        held.map_err(TaskError::permanent)?,
                    )),
                    () = self.clock.sleep(cluster.max_wait) => {
                        Err(TaskError::defer(cluster.max_wait, "pool_wait"))
                    }
                }
            }
        }
    }
}
