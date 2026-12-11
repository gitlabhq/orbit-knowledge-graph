use std::str::FromStr;

use crate::api::{Dialect, ServerVersion, StoreBundle, StoreError, StoreName, StorePolicy};
use crate::protocol::parse::assemble_bundle;

include!(concat!(env!("OUT_DIR"), "/embedded_stores.rs"));

pub const ENGINE_MINIMUM_CLICKHOUSE: ServerVersion = ServerVersion::new(26, 6, 0, 0);

pub fn engine_clickhouse_bundle() -> Result<StoreBundle, StoreError> {
    let files = ENGINE_CLICKHOUSE_STEPS
        .iter()
        .map(|(name, sql)| ((*name).to_owned(), (*sql).to_owned()))
        .collect();

    assemble_bundle(
        StoreName::from_str("engine")?,
        Dialect::ClickHouse,
        ENGINE_MINIMUM_CLICKHOUSE,
        StorePolicy::Rebuildable,
        files,
    )
}
