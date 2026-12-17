use arrow::record_batch::RecordBatch;
use clickhouse_client::{ArrowClickHouseClient, ArrowQuery};
use ontology::InternalVisibility;
use orbit_log_fields::debug;
use orbit_utils::traversal_path::{TraversalPath, TraversalPathTrie, chunk_for_array_param};
use query_engine::compiler::SecurityContext;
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PathFilterPlan {
    Unfiltered,
    Filtered(PathFilter),
    NoVisiblePaths,
}

pub(crate) struct AuthorizedEntityPaths {
    prefixes: Vec<TraversalPath>,
    exacts: Vec<TraversalPath>,
}

impl AuthorizedEntityPaths {
    pub fn new(
        security_context: &SecurityContext,
        visibility: Option<InternalVisibility>,
        required_role: u32,
    ) -> Self {
        let granted = security_context.prefix_paths_at_least(required_role);
        let exacts = match visibility {
            Some(visibility @ (InternalVisibility::Group | InternalVisibility::Project)) => {
                security_context.exact_paths_for(visibility, required_role)
            }
            _ => Vec::new(),
        };
        Self {
            prefixes: TraversalPathTrie::from_paths(&granted).to_minimal_prefixes(),
            exacts: exacts.into_iter().cloned().collect(),
        }
    }

    pub fn filter_for_single_path(&self, scope: &TraversalPath) -> PathFilterPlan {
        self.plan(
            std::slice::from_ref(scope),
            |prefix| prefix.is_descendant_of(scope),
            |exact| exact.is_descendant_of(scope),
        )
    }

    pub fn filter_across_paths(&self, scopes: &[TraversalPath]) -> PathFilterPlan {
        self.plan(
            scopes,
            |prefix| scopes.iter().any(|scope| scope.overlaps(prefix)),
            |exact| scopes.iter().any(|scope| exact.is_descendant_of(scope)),
        )
    }

    fn plan(
        &self,
        scopes: &[TraversalPath],
        keep_prefix: impl Fn(&TraversalPath) -> bool,
        keep_exact: impl Fn(&TraversalPath) -> bool,
    ) -> PathFilterPlan {
        let prefix_refs: Vec<&TraversalPath> = self.prefixes.iter().collect();
        if scopes
            .iter()
            .all(|scope| scope.is_within_scope(&prefix_refs))
        {
            return PathFilterPlan::Unfiltered;
        }
        let filter = PathFilter {
            prefixes: self
                .prefixes
                .iter()
                .filter(|prefix| keep_prefix(prefix))
                .cloned()
                .collect(),
            exacts: self
                .exacts
                .iter()
                .filter(|exact| keep_exact(exact))
                .cloned()
                .collect(),
        };
        if filter.is_empty() {
            PathFilterPlan::NoVisiblePaths
        } else {
            PathFilterPlan::Filtered(filter)
        }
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
    use query_engine::compiler::AuthorizedPath;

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

    fn tp(path: &str) -> TraversalPath {
        TraversalPath::from(path)
    }

    fn context(paths: Vec<AuthorizedPath>) -> SecurityContext {
        SecurityContext::new_with_roles(1, paths).unwrap()
    }

    fn project_paths(context: &SecurityContext) -> AuthorizedEntityPaths {
        AuthorizedEntityPaths::new(context, Some(InternalVisibility::Project), 20)
    }

    #[test]
    fn single_path_plan_separates_granted_partial_and_hidden_scopes() {
        let context = context(vec![
            AuthorizedPath::new("1/100/", 20),
            AuthorizedPath::new("1/100/200/", 20),
            AuthorizedPath::new("1/300/400/", 20),
            AuthorizedPath::exact("1/300/500/", 20, vec![InternalVisibility::Project]),
        ]);
        let paths = project_paths(&context);

        assert_eq!(
            paths.filter_for_single_path(&tp("1/100/200/")),
            PathFilterPlan::Unfiltered
        );
        assert_eq!(
            paths.filter_for_single_path(&tp("1/300/")),
            PathFilterPlan::Filtered(PathFilter {
                prefixes: vec![tp("1/300/400/")],
                exacts: vec![tp("1/300/500/")],
            })
        );
        assert_eq!(
            paths.filter_for_single_path(&tp("1/999/")),
            PathFilterPlan::NoVisiblePaths
        );
    }

    #[test]
    fn code_exact_grants_never_widen_the_filter() {
        let context = context(vec![AuthorizedPath::exact(
            "1/300/500/",
            20,
            vec![InternalVisibility::Code],
        )]);
        let paths = AuthorizedEntityPaths::new(&context, Some(InternalVisibility::Code), 20);

        assert_eq!(
            paths.filter_for_single_path(&tp("1/300/")),
            PathFilterPlan::NoVisiblePaths
        );
    }

    #[test]
    fn multi_path_plan_keeps_ancestor_grants_and_skips_the_filter_when_all_granted() {
        let context = context(vec![AuthorizedPath::new("1/100/", 20)]);
        let paths = project_paths(&context);

        assert_eq!(
            paths.filter_across_paths(&[tp("1/100/200/"), tp("1/100/")]),
            PathFilterPlan::Unfiltered
        );
        assert_eq!(
            paths.filter_across_paths(&[tp("1/"), tp("1/100/200/")]),
            PathFilterPlan::Filtered(PathFilter {
                prefixes: vec![tp("1/100/")],
                exacts: vec![],
            })
        );
        assert_eq!(
            paths.filter_across_paths(&[tp("1/999/")]),
            PathFilterPlan::NoVisiblePaths
        );
    }
}
