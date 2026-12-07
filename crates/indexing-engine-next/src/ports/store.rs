use async_trait::async_trait;

pub use crate::protocol::versioned::{DeleteOutcome, Revision, Versioned, WriteOutcome};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum TimerKey {
    Planner { planner: String, timer: String },
    Reconciler { reconciler: String },
}

#[async_trait]
pub trait VersionedStore<K, V>: Send + Sync {
    async fn read(&self, key: &K) -> anyhow::Result<Versioned<V>>;
    async fn write(&self, key: &K, expected: Revision, value: &V) -> anyhow::Result<WriteOutcome>;
    async fn delete(&self, key: &K, expected: Revision) -> anyhow::Result<DeleteOutcome>;
}
