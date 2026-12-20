use std::fmt::Write as _;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

pub use crate::protocol::versioned::{DeleteOutcome, Revision, Versioned, WriteOutcome};

use super::queue::WorkerKey;
use crate::api::TaskId;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum TimerKey {
    Planner { planner: String, timer: String },
    Reconciler { reconciler: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PoolPermitKey {
    pub pool: String,
    pub key: Option<String>,
    pub seat: u32,
}

#[async_trait]
pub trait KeyValueStore: Send + Sync {
    async fn read(&self, key: &str) -> anyhow::Result<Versioned<Bytes>>;
    async fn write(
        &self,
        key: &str,
        expected: Revision,
        value: Bytes,
    ) -> anyhow::Result<WriteOutcome>;
    async fn delete(&self, key: &str, expected: Revision) -> anyhow::Result<DeleteOutcome>;
}

pub trait StoreKey: Send + Sync {
    fn encode_key(&self) -> String;
}

pub struct TypedStore<K, V> {
    store: Arc<dyn KeyValueStore>,
    prefix: &'static str,
    entry: PhantomData<fn() -> (K, V)>,
}

impl<K, V> Clone for TypedStore<K, V> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            prefix: self.prefix,
            entry: PhantomData,
        }
    }
}

impl<K: StoreKey, V> TypedStore<K, V> {
    pub fn new(store: Arc<dyn KeyValueStore>, prefix: &'static str) -> Self {
        Self {
            store,
            prefix,
            entry: PhantomData,
        }
    }

    pub fn entry_name(&self, key: &K) -> String {
        format!("{}.{}", self.prefix, key.encode_key())
    }

    pub async fn read(&self, key: &K) -> anyhow::Result<Versioned<V>>
    where
        V: DeserializeOwned,
    {
        let entry = self.store.read(&self.entry_name(key)).await?;
        let value = entry
            .value
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?;
        Ok(Versioned {
            value,
            revision: entry.revision,
        })
    }

    pub async fn write(
        &self,
        key: &K,
        expected: Revision,
        value: &V,
    ) -> anyhow::Result<WriteOutcome>
    where
        V: Serialize,
    {
        let bytes = Bytes::from(serde_json::to_vec(value)?);
        self.store
            .write(&self.entry_name(key), expected, bytes)
            .await
    }

    pub async fn delete(&self, key: &K, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        self.store.delete(&self.entry_name(key), expected).await
    }
}

impl StoreKey for TaskId {
    fn encode_key(&self) -> String {
        self.as_uuid().simple().to_string()
    }
}

impl StoreKey for TimerKey {
    fn encode_key(&self) -> String {
        match self {
            TimerKey::Planner { planner, timer } => format!("planner.{planner}.{timer}"),
            TimerKey::Reconciler { reconciler } => format!("reconciler.{reconciler}"),
        }
    }
}

impl StoreKey for WorkerKey {
    fn encode_key(&self) -> String {
        let mut name = format!("{}.", self.worker);
        append_hex(&mut name, &self.key.to_string());
        name
    }
}

impl StoreKey for PoolPermitKey {
    fn encode_key(&self) -> String {
        let mut name = format!("{}.", self.pool);
        match &self.key {
            Some(key) => {
                name.push('k');
                append_hex(&mut name, key);
            }
            None => name.push_str("unknown"),
        }
        let _ = write!(name, ".{}", self.seat);
        name
    }
}

fn append_hex(out: &mut String, text: &str) {
    for byte in text.bytes() {
        let _ = write!(out, "{byte:02x}");
    }
}
