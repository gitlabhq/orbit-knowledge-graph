use std::fmt::Write as _;
use std::marker::PhantomData;
use std::time::Duration;

use async_nats::header::{NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, NATS_MESSAGE_TTL};
use async_nats::jetstream::context::PublishError;
use async_nats::jetstream::kv::{self, Operation, UpdateError, UpdateErrorKind};
use async_nats::{HeaderMap, HeaderValue, jetstream};
use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::resources::DELETED_ENTRY_TTL;
use crate::task::{TaskId, WorkerKey};
use crate::versioned::{DeleteOutcome, Revision, Versioned, VersionedStore, WriteOutcome};

pub(super) struct NatsVersionedStore<K, V> {
    jetstream: jetstream::Context,
    bucket: kv::Store,
    prefix: &'static str,
    expire_after: Option<Duration>,
    entry: PhantomData<fn() -> (K, V)>,
}

pub(super) trait EntryName {
    fn entry_name(&self) -> String;
}

impl<K: EntryName, V> NatsVersionedStore<K, V> {
    pub(super) fn new(
        jetstream: jetstream::Context,
        bucket: kv::Store,
        prefix: &'static str,
    ) -> Self {
        Self {
            jetstream,
            bucket,
            prefix,
            expire_after: None,
            entry: PhantomData,
        }
    }

    pub(super) fn expiring_after(self, expire_after: Duration) -> Self {
        Self {
            expire_after: Some(expire_after),
            ..self
        }
    }

    fn name(&self, key: &K) -> String {
        format!("{}.{}", self.prefix, key.entry_name())
    }

    async fn publish_if_current(
        &self,
        key: &K,
        expected: Revision,
        bytes: Vec<u8>,
    ) -> Result<u64, PublishError> {
        let subject = format!("{}{}", self.bucket.prefix, self.name(key));
        let mut headers = HeaderMap::new();
        headers.insert(
            NATS_EXPECTED_LAST_SUBJECT_SEQUENCE,
            HeaderValue::from(expected.0),
        );
        if let Some(expire_after) = self.expire_after {
            headers.insert(NATS_MESSAGE_TTL, HeaderValue::from(expire_after.as_secs()));
        }

        let ack = self
            .jetstream
            .publish_with_headers(subject, headers, bytes.into())
            .await?;
        Ok(ack.await?.sequence)
    }
}

impl EntryName for TaskId {
    fn entry_name(&self) -> String {
        self.as_uuid().simple().to_string()
    }
}

impl EntryName for WorkerKey {
    fn entry_name(&self) -> String {
        let mut name = format!("{}.", self.worker);
        for byte in self.key.to_string().bytes() {
            let _ = write!(name, "{byte:02x}");
        }
        name
    }
}

#[async_trait]
impl<K, V> VersionedStore<K, V> for NatsVersionedStore<K, V>
where
    K: EntryName + Send + Sync,
    V: Serialize + DeserializeOwned + Send + Sync,
{
    async fn read(&self, key: &K) -> anyhow::Result<Versioned<V>> {
        let Some(entry) = self.bucket.entry(self.name(key)).await? else {
            return Ok(Versioned::absent());
        };
        let value = match entry.operation {
            Operation::Put => Some(serde_json::from_slice(&entry.value)?),
            Operation::Delete | Operation::Purge => None,
        };
        Ok(Versioned {
            value,
            revision: Revision(entry.revision),
        })
    }

    async fn write(&self, key: &K, expected: Revision, value: &V) -> anyhow::Result<WriteOutcome> {
        let bytes = serde_json::to_vec(value)?;
        let updated = self.publish_if_current(key, expected, bytes).await;
        match updated.map_err(UpdateError::from) {
            Ok(revision) => Ok(WriteOutcome::Written(Revision(revision))),
            Err(error) if error.kind() == UpdateErrorKind::WrongLastRevision => {
                Ok(WriteOutcome::Conflict)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn delete(&self, key: &K, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        let deleted = self
            .bucket
            .purge_expect_revision_with_ttl(self.name(key), expected.0, DELETED_ENTRY_TTL)
            .await;
        match deleted {
            Ok(()) => Ok(DeleteOutcome::Deleted),
            Err(error) if error.kind() == UpdateErrorKind::WrongLastRevision => {
                Ok(DeleteOutcome::Conflict)
            }
            Err(error) => Err(error.into()),
        }
    }
}
