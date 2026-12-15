use std::sync::Arc;

use query_data_model::{ClickHouseDataModel, DataModelError, DuckDbDataModel};
pub use settings::{DuckDbSettings, QuerySettings};

pub fn clickhouse(
    ontology: Arc<ontology::Ontology>,
    settings: settings::QuerySettings,
) -> Result<Arc<ClickHouseDataModel>, DataModelError> {
    ClickHouseDataModel::derive(ontology, settings).map(Arc::new)
}

pub fn duckdb(
    ontology: &ontology::Ontology,
    settings: settings::DuckDbSettings,
) -> Result<Arc<DuckDbDataModel>, DataModelError> {
    let mut ontology = ontology.clone();
    ontology.remove_data_model_optimizations();
    DuckDbDataModel::derive(Arc::new(ontology), settings).map(Arc::new)
}
