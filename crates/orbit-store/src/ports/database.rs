use async_trait::async_trait;

use crate::api::{Dialect, MigrationRecord, StoreName};

#[async_trait]
pub trait SqlDatabase: Send + Sync {
    fn dialect(&self) -> Dialect;

    async fn server_version(&self) -> anyhow::Result<String>;

    async fn create_migrations_table(&self) -> anyhow::Result<()>;

    async fn list_migrations(&self, store: &StoreName) -> anyhow::Result<Vec<MigrationRecord>>;

    async fn record_migration(&self, record: &MigrationRecord) -> anyhow::Result<()>;

    async fn run_ddl(&self, statement: &str) -> anyhow::Result<()>;

    async fn list_tables(&self) -> anyhow::Result<Vec<String>>;

    async fn rename_table(&self, from: &str, to: &str) -> anyhow::Result<()>;
}
