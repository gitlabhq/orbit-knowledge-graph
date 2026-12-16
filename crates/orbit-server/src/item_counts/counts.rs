use std::collections::HashMap;

use clickhouse_client::{ArrowClickHouseClient, FromArrowColumn};
use futures::StreamExt;
use orbit_utils::traversal_path::TraversalPath;
use settings::{QueryConfig, QuerySettings};
use tonic::Status;

use super::visibility::{Visibility, VisibleEntity};
use crate::status_query::{
    bind_prefix_parameters, build_prefix_match_condition, fetch_status_query_batches,
    map_column_extraction_error,
};

const COUNT_CACHE_TTL_SECONDS: u32 = 5;
const MAX_CONCURRENT_COUNT_QUERIES: usize = 8;
const PARALLEL_REPLICA_SETTINGS: [(&str, &str); 2] = [
    ("enable_parallel_replicas", "1"),
    (
        "parallel_replicas_min_number_of_rows_per_replica",
        "50000000",
    ),
];
pub type ScopeCounts = HashMap<String, Result<HashMap<String, i64>, Status>>;

pub async fn count_visible_entities(
    client: &ArrowClickHouseClient,
    settings: &QuerySettings,
    scopes: &[&TraversalPath],
    visibility: &Visibility,
    parallel_replicas: bool,
) -> ScopeCounts {
    let config = count_query_config(settings);
    let queries: Vec<_> = scopes
        .iter()
        .enumerate()
        .map(|(index, scope)| {
            count_scope(
                client,
                &config,
                (index, scope),
                visibility.entities_in_scope(index),
                parallel_replicas,
            )
        })
        .collect();
    futures::stream::iter(queries)
        .buffer_unordered(MAX_CONCURRENT_COUNT_QUERIES)
        .collect()
        .await
}

async fn count_scope(
    client: &ArrowClickHouseClient,
    config: &QueryConfig,
    (scope_index, scope): (usize, &TraversalPath),
    entities: Vec<&VisibleEntity>,
    parallel_replicas: bool,
) -> (String, Result<HashMap<String, i64>, Status>) {
    (
        scope.as_str().to_string(),
        read_scope_counts(
            client,
            config,
            (scope_index, scope),
            entities,
            parallel_replicas,
        )
        .await,
    )
}

async fn read_scope_counts(
    client: &ArrowClickHouseClient,
    config: &QueryConfig,
    (scope_index, scope): (usize, &TraversalPath),
    entities: Vec<&VisibleEntity>,
    parallel_replicas: bool,
) -> Result<HashMap<String, i64>, Status> {
    if entities.is_empty() {
        return Ok(HashMap::new());
    }
    let sql = entities
        .iter()
        .enumerate()
        .map(|(index, entity)| build_entity_count_query(index, entity, scope_index))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let batches = fetch_status_query_batches(client, &sql, "entity counts", config, |query| {
        let query = entities
            .iter()
            .enumerate()
            .fold(query, |query, (index, entity)| {
                let query =
                    bind_prefix_parameters(query, &build_scope_parameter_name(index), &[scope]);
                match entity.scope_filters.get(&scope_index) {
                    Some(filter) => filter.bind(query, &build_filter_parameter_name(index)),
                    None => query,
                }
            });
        PARALLEL_REPLICA_SETTINGS
            .into_iter()
            .filter(|_| parallel_replicas)
            .fold(query, |query, (name, value)| {
                query.with_setting(name, value)
            })
    })
    .await?;

    let names = String::extract_column(&batches, 0).map_err(map_column_extraction_error)?;
    let counts = i64::extract_column(&batches, 1).map_err(map_column_extraction_error)?;
    Ok(names.into_iter().zip(counts).collect())
}

fn build_entity_count_query(index: usize, entity: &VisibleEntity, scope_index: usize) -> String {
    let in_scopes =
        build_prefix_match_condition("d.traversal_path", &build_scope_parameter_name(index), 1);
    let visible = entity
        .scope_filters
        .get(&scope_index)
        .map(|filter| {
            format!(
                " AND {}",
                filter.condition("d.traversal_path", &build_filter_parameter_name(index))
            )
        })
        .unwrap_or_default();
    format!(
        "SELECT '{name}' AS entity, toInt64(uniqIf(d.id, d._deleted = 0)) AS cnt \
           FROM {table} AS d \
          WHERE {in_scopes}{visible}",
        name = entity.name,
        table = entity.table,
    )
}

fn build_filter_parameter_name(index: usize) -> String {
    format!("visible_{index}")
}

fn build_scope_parameter_name(index: usize) -> String {
    format!("scope_{index}")
}

fn count_query_config(settings: &QuerySettings) -> QueryConfig {
    QueryConfig {
        query_cache_ttl: Some(COUNT_CACHE_TTL_SECONDS),
        ..settings.default.clone()
    }
}
