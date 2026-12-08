use async_trait::async_trait;

pub use crate::protocol::versioned::{DeleteOutcome, Revision, Versioned, WriteOutcome};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum TimerKey {
    Planner { planner: String, timer: String },
    Reconciler { reconciler: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PoolPermitKey {
    pub pool: String,
    pub key: Option<String>,
    pub slot: u32,
}

#[async_trait]
pub trait VersionedStore<K, V>: Send + Sync {
    async fn read(&self, key: &K) -> anyhow::Result<Versioned<V>>;
    async fn write(&self, key: &K, expected: Revision, value: &V) -> anyhow::Result<WriteOutcome>;
    async fn delete(&self, key: &K, expected: Revision) -> anyhow::Result<DeleteOutcome>;
}
