use async_trait::async_trait;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned<V> {
    pub value: Option<V>,
    pub revision: Revision,
}

impl<V> Versioned<V> {
    pub fn absent() -> Self {
        Self {
            value: None,
            revision: Revision(0),
        }
    }
}

pub enum WriteOutcome {
    Written(Revision),
    Conflict,
}

pub enum DeleteOutcome {
    Deleted,
    Conflict,
}

#[async_trait]
pub trait VersionedStore<K, V>: Send + Sync {
    async fn read(&self, key: &K) -> anyhow::Result<Versioned<V>>;
    async fn write(&self, key: &K, expected: Revision, value: &V) -> anyhow::Result<WriteOutcome>;
    async fn delete(&self, key: &K, expected: Revision) -> anyhow::Result<DeleteOutcome>;
}
