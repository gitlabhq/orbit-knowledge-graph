use std::collections::HashMap;

use clickhouse_client::{ArrowClickHouseClient, FromArrowColumn};
use futures::StreamExt;
use orbit_server_config::QueryConfig;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::passes::internal_visibility;
use query_engine::compiler::{DEFAULT_PATH_ACCESS_LEVEL, QueryType, SecurityContext};
use tonic::Status;

use super::visibility::{Visibility, VisibleEntity};
use crate::status_query::{
    bind_prefix_parameters, build_prefix_match_condition, fetch_status_query_batches,
    map_column_extraction_error, uncached_query_config,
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
    scopes: &[&TraversalPath],
    visibility: &Visibility,
    security_context: &SecurityContext,
    parallel_replicas: bool,
) -> ScopeCounts {
    let queries: Vec<_> = scopes
        .iter()
        .enumerate()
        .map(|(index, scope)| {
            count_scope(
                client,
                scope,
                visibility.entities_in_scope(index),
                security_context,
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
    scope: &TraversalPath,
    entities: Vec<&VisibleEntity>,
    security_context: &SecurityContext,
    parallel_replicas: bool,
) -> (String, Result<HashMap<String, i64>, Status>) {
    (
        scope.as_str().to_string(),
        read_scope_counts(client, scope, entities, security_context, parallel_replicas).await,
    )
}

async fn read_scope_counts(
    client: &ArrowClickHouseClient,
    scope: &TraversalPath,
    entities: Vec<&VisibleEntity>,
    security_context: &SecurityContext,
    parallel_replicas: bool,
) -> Result<HashMap<String, i64>, Status> {
    if entities.is_empty() {
        return Ok(HashMap::new());
    }
    let member_paths: Vec<&str> = security_context
        .paths_at_least(DEFAULT_PATH_ACCESS_LEVEL)
        .into_iter()
        .map(TraversalPath::as_str)
        .collect();
    let uses_internal_visibility = entities.iter().any(|entity| entity.use_internal_visibility);
    let sql = entities
        .iter()
        .enumerate()
        .map(|(index, entity)| {
            build_entity_count_query(index, entity, security_context, member_paths.len())
        })
        .collect::<Result<Vec<_>, _>>()?
        .join(" UNION ALL ");
    let query_config = if uses_internal_visibility {
        uncached_query_config()
    } else {
        count_query_config()
    };
    let batches =
        fetch_status_query_batches(client, &sql, "entity counts", &query_config, |query| {
            let query = (0..entities.len()).fold(query, |query, index| {
                let query =
                    bind_prefix_parameters(query, &build_scope_parameter_name(index), &[scope]);
                if entities[index].use_internal_visibility && !member_paths.is_empty() {
                    bind_prefix_parameters(
                        query,
                        &build_member_parameter_name(index),
                        &member_paths,
                    )
                } else {
                    query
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

fn build_entity_count_query(
    index: usize,
    entity: &VisibleEntity,
    security_context: &SecurityContext,
    member_path_count: usize,
) -> Result<String, Status> {
    let in_scopes =
        build_prefix_match_condition("d.traversal_path", &build_scope_parameter_name(index), 1);
    let visibility_filter = if entity.use_internal_visibility {
        let internal_predicate = internal_visibility::sql_predicate_for_table(
            security_context,
            &entity.table,
            "d.traversal_path",
            Some(QueryType::Aggregation),
        )
        .ok_or_else(|| {
            Status::internal(format!(
                "internal visibility predicate unavailable for table {}",
                entity.table
            ))
        })?;
        if member_path_count > 0 {
            let member_condition = build_prefix_match_condition(
                "d.traversal_path",
                &build_member_parameter_name(index),
                member_path_count,
            );
            format!(" AND (({member_condition}) OR {internal_predicate})")
        } else {
            format!(" AND {internal_predicate}")
        }
    } else {
        String::new()
    };
    Ok(format!(
        "SELECT '{name}' AS entity, toInt64(uniqIf(d.id, d._deleted = 0)) AS cnt \
           FROM {table} AS d \
          WHERE {in_scopes}{visibility_filter}",
        name = entity.name,
        table = entity.table,
    ))
}

fn build_scope_parameter_name(index: usize) -> String {
    format!("scope_{index}")
}

fn build_member_parameter_name(index: usize) -> String {
    format!("member_{index}")
}

fn count_query_config() -> QueryConfig {
    QueryConfig {
        query_cache_ttl: Some(COUNT_CACHE_TTL_SECONDS),
        ..orbit_server_config::query::default_config()
    }
}
