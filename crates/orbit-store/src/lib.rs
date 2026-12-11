#![deny(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::unreachable,
    clippy::unwrap_used
)]

pub mod api;
pub mod clickhouse;
pub mod ports;
pub mod protocol;
pub mod runner;
#[cfg(any(test, feature = "testkit"))]
pub mod testkit;

pub use api::{
    BinaryVersion, Checksum, Dialect, MIGRATIONS_TABLE, MigrationOutcome, MigrationRecord,
    MigrationStatus, MigrationStep, ServerVersion, SqlPolicyError, StepKind, StepSource,
    StepVersion, StoreBundle, StoreError, StoreName, StorePolicy,
};
pub use protocol::embedded::{ENGINE_MINIMUM_CLICKHOUSE, engine_clickhouse_bundle};
pub use runner::StoreMigrator;
