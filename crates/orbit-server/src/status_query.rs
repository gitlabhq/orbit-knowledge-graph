use arrow::record_batch::RecordBatch;
use clickhouse_client::{ArrowClickHouseClient, ArrowQuery};
use orbit_log_fields::debug;
use orbit_utils::traversal_path::TraversalPath;
use orbit_utils::traversal_path::chunk_for_array_param;
use serde::Serialize;
use settings::{QueryConfig, QuerySettings};
use tonic::Status;

pub(crate) async fn fetch_status_query_batches(
    client: &ArrowClickHouseClient,
    sql: &str,
    label: &str,
    config: &QueryConfig,
    bind_params: impl FnOnce(ArrowQuery) -> ArrowQuery,
) -> Result<Vec<RecordBatch>, Status> {
    let settings = config
        .to_http_settings()
        .map_err(|e| Status::internal(format!("query settings error ({label}): {e}")))?;

    debug!(
        expanded(SQL) = sql,
        safe(QUERY_NAME) = label,
        "Status query"
    );

    bind_params(client.query(sql).with_settings(settings))
        .fetch_arrow()
        .await
        .map_err(|e| Status::internal(format!("ClickHouse error ({label}): {e}")))
}

pub(crate) fn build_prefix_match_condition(
    column: &str,
    param: &str,
    prefix_count: usize,
) -> String {
    let conditions: Vec<String> = (0..prefix_count)
        .map(|index| format!("startsWith({column}, {{{param}_{index}:String}})"))
        .collect();
    format!("({})", conditions.join(" OR "))
}

pub(crate) fn bind_prefix_parameters(
    query: ArrowQuery,
    param: &str,
    prefixes: &[impl Serialize],
) -> ArrowQuery {
    prefixes
        .iter()
        .enumerate()
        .fold(query, |query, (index, prefix)| {
            query.param(&format!("{param}_{index}"), prefix)
        })
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PathFilter {
    pub prefixes: Vec<TraversalPath>,
    pub exacts: Vec<TraversalPath>,
}

impl PathFilter {
    pub fn is_empty(&self) -> bool {
        self.prefixes.is_empty() && self.exacts.is_empty()
    }

    pub fn condition(&self, column: &str, param: &str) -> String {
        let mut conditions = Vec::new();
        if !self.prefixes.is_empty() {
            conditions.push(build_prefix_match_condition(
                column,
                &format!("{param}_prefix"),
                self.prefixes.len(),
            ));
        }
        let exact_refs: Vec<&TraversalPath> = self.exacts.iter().collect();
        conditions.extend(
            (0..chunk_for_array_param(&exact_refs).len())
                .map(|chunk| format!("{column} IN {{{param}_exact_{chunk}:Array(String)}}")),
        );
        if conditions.is_empty() {
            return "false".to_string();
        }
        format!("({})", conditions.join(" OR "))
    }

    pub fn bind(&self, query: ArrowQuery, param: &str) -> ArrowQuery {
        let prefixes: Vec<&str> = self.prefixes.iter().map(TraversalPath::as_str).collect();
        let query = bind_prefix_parameters(query, &format!("{param}_prefix"), &prefixes);
        let exact_refs: Vec<&TraversalPath> = self.exacts.iter().collect();
        chunk_for_array_param(&exact_refs)
            .into_iter()
            .enumerate()
            .fold(query, |query, (chunk, paths)| {
                let paths: Vec<&str> = paths.into_iter().map(TraversalPath::as_str).collect();
                query.param(&format!("{param}_exact_{chunk}"), &paths)
            })
    }
}

pub(crate) fn map_column_extraction_error(error: impl std::fmt::Display) -> Status {
    Status::internal(error.to_string())
}

pub(crate) fn uncached_query_config(settings: &QuerySettings) -> QueryConfig {
    QueryConfig {
        use_query_cache: Some(false),
        ..settings.default.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_paths_split_into_several_array_parameters() {
        let filter = PathFilter {
            prefixes: vec![TraversalPath::from("1/100/")],
            exacts: (0..20_000)
                .map(|id| TraversalPath::from(format!("1/100/{id}/")))
                .collect(),
        };

        let condition = filter.condition("d.traversal_path", "visible");

        assert!(condition.contains("startsWith(d.traversal_path, {visible_prefix_0:String})"));
        assert!(condition.contains("{visible_exact_0:Array(String)}"));
        assert!(condition.contains("{visible_exact_1:Array(String)}"));
        assert!(PathFilter::default().condition("c", "v") == "false");
    }
}
