use async_nats::jetstream::kv::{self, Operation, UpdateErrorKind};
use async_trait::async_trait;

use super::resources::DELETED_ENTRY_TTL;
use crate::ports::store::{DeleteOutcome, KeyValueStore, Revision, Versioned, WriteOutcome};

pub(super) struct NatsKeyValueStore {
    bucket: kv::Store,
}

impl NatsKeyValueStore {
    pub(super) fn new(bucket: kv::Store) -> Self {
        Self { bucket }
    }
}

#[async_trait]
impl KeyValueStore for NatsKeyValueStore {
    async fn read(&self, key: &str) -> anyhow::Result<Versioned<Vec<u8>>> {
        let Some(entry) = self.bucket.entry(key).await? else {
            return Ok(Versioned::absent());
        };
        let value = match entry.operation {
            Operation::Put => Some(entry.value.to_vec()),
            Operation::Delete | Operation::Purge => None,
        };
        Ok(Versioned {
            value,
            revision: Revision(entry.revision),
        })
    }

    async fn write(
        &self,
        key: &str,
        expected: Revision,
        value: &[u8],
    ) -> anyhow::Result<WriteOutcome> {
        let updated = self
            .bucket
            .update(key, value.to_vec().into(), expected.0)
            .await;
        match updated {
            Ok(revision) => Ok(WriteOutcome::Written(Revision(revision))),
            Err(error) if error.kind() == UpdateErrorKind::WrongLastRevision => {
                Ok(WriteOutcome::Conflict)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn delete(&self, key: &str, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        let deleted = self
            .bucket
            .purge_expect_revision_with_ttl(key, expected.0, DELETED_ENTRY_TTL)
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
