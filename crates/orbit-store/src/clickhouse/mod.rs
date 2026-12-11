use std::str::FromStr;

use anyhow::bail;
use async_trait::async_trait;
use clickhouse::{Client, Row};
use serde::Deserialize;

use crate::api::{
    BinaryVersion, Checksum, Dialect, MigrationRecord, MigrationStatus, StepVersion, StoreName,
};
use crate::ports::database::SqlDatabase;

const CREATE_MIGRATIONS_TABLE_SQL: &str = "\
CREATE TABLE IF NOT EXISTS engine_schema_migrations (
    store LowCardinality(String),
    version UInt32,
    name String,
    checksum FixedString(64),
    status Enum8('seen' = 1, 'applied' = 2, 'failed' = 3),
    error String DEFAULT '',
    binary LowCardinality(String),
    applied_at DateTime64(6, 'UTC') DEFAULT now64(6)
) ENGINE = ReplacingMergeTree(applied_at)
ORDER BY (store, version)";

const LIST_MIGRATIONS_SQL: &str = "\
SELECT
    store,
    version,
    name,
    toString(checksum) AS checksum,
    toString(status) AS status,
    error,
    binary,
    toUnixTimestamp64Micro(applied_at) AS applied_at_micros
FROM engine_schema_migrations FINAL
WHERE store = ?
ORDER BY version ASC";

const RECORD_MIGRATION_SQL: &str = "\
INSERT INTO engine_schema_migrations
    (store, version, name, checksum, status, error, binary, applied_at)
VALUES
    (?, ?, ?, ?, ?, ?, ?, fromUnixTimestamp64Micro(?))";

const LIST_TABLES_SQL: &str = "\
SELECT name
FROM system.tables
WHERE database = currentDatabase()
ORDER BY name ASC";

#[derive(Row, Deserialize)]
struct MigrationRow {
    store: String,
    version: u32,
    name: String,
    checksum: String,
    status: String,
    error: String,
    binary: String,
    applied_at_micros: i64,
}

#[derive(Clone)]
pub struct ClickHouseDatabase {
    client: Client,
}

impl ClickHouseDatabase {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl SqlDatabase for ClickHouseDatabase {
    fn dialect(&self) -> Dialect {
        Dialect::ClickHouse
    }

    async fn server_version(&self) -> anyhow::Result<String> {
        let version: String = self.client.query("SELECT version()").fetch_one().await?;
        orbit_log_fields::info!(
            safe(CLICKHOUSE_VERSION) = version.as_str(),
            "read ClickHouse server version for store migration"
        );
        Ok(version)
    }

    async fn create_migrations_table(&self) -> anyhow::Result<()> {
        self.client
            .query(CREATE_MIGRATIONS_TABLE_SQL)
            .execute()
            .await?;
        Ok(())
    }

    async fn list_migrations(&self, store: &StoreName) -> anyhow::Result<Vec<MigrationRecord>> {
        let rows: Vec<MigrationRow> = self
            .client
            .query(LIST_MIGRATIONS_SQL)
            .bind(store.as_str())
            .fetch_all()
            .await?;
        rows.into_iter().map(decode_migration_row).collect()
    }

    async fn record_migration(&self, record: &MigrationRecord) -> anyhow::Result<()> {
        self.client
            .query(RECORD_MIGRATION_SQL)
            .bind(record.store.as_str())
            .bind(record.version.get())
            .bind(record.name.as_str())
            .bind(record.checksum.as_str())
            .bind(record.status.as_str())
            .bind(record.error.as_str())
            .bind(record.binary.as_str())
            .bind(record.applied_at_micros)
            .execute()
            .await?;

        Ok(())
    }

    async fn run_ddl(&self, statement: &str) -> anyhow::Result<()> {
        self.client.query(statement).execute().await?;
        Ok(())
    }

    async fn list_tables(&self) -> anyhow::Result<Vec<String>> {
        Ok(self.client.query(LIST_TABLES_SQL).fetch_all().await?)
    }

    async fn rename_table(&self, from: &str, to: &str) -> anyhow::Result<()> {
        check_table_identifier(from)?;
        check_table_identifier(to)?;
        let sql = format!("RENAME TABLE `{from}` TO `{to}`");
        self.client.query(&sql).execute().await?;
        Ok(())
    }
}

fn decode_migration_row(row: MigrationRow) -> anyhow::Result<MigrationRecord> {
    let status = match row.status.as_str() {
        "seen" => MigrationStatus::Seen,
        "applied" => MigrationStatus::Applied,
        "failed" => MigrationStatus::Failed,
        other => bail!("unknown migration status {other:?}"),
    };

    Ok(MigrationRecord {
        store: StoreName::from_str(&row.store)?,
        version: StepVersion(row.version),
        name: row.name,
        checksum: Checksum::from_str(&row.checksum)?,
        status,
        error: row.error,
        binary: BinaryVersion::from_str(&row.binary)?,
        applied_at_micros: row.applied_at_micros,
    })
}

fn check_table_identifier(name: &str) -> anyhow::Result<()> {
    let valid = !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    if !valid {
        bail!("unsafe ClickHouse table identifier: {name:?}");
    }
    Ok(())
}
