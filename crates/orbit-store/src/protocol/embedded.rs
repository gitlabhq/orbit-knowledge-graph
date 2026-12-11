use std::str::FromStr;

use crate::api::{
    Dialect, ServerVersion, StepSource, StoreBundle, StoreError, StoreName, StorePolicy,
};
use crate::protocol::parse::assemble_bundle;

pub struct EmbeddedStep {
    pub filename: &'static str,
    pub sql: &'static str,
}

include!(concat!(env!("OUT_DIR"), "/embedded_stores.rs"));

pub const ENGINE_MINIMUM_CLICKHOUSE: ServerVersion = ServerVersion::new(26, 6, 0, 0);

pub fn engine_clickhouse_bundle() -> Result<StoreBundle, StoreError> {
    let sources = ENGINE_CLICKHOUSE_STEPS
        .iter()
        .map(|step| StepSource::new(step.filename, step.sql))
        .collect();

    assemble_bundle(
        StoreName::from_str("engine")?,
        Dialect::ClickHouse,
        ENGINE_MINIMUM_CLICKHOUSE,
        StorePolicy::Rebuildable,
        sources,
    )
}
