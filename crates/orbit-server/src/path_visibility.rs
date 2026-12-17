use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use clickhouse_client::{ArrowClickHouseClient, FromArrowColumn};
use ontology::InternalVisibility;
use orbit_log_fields::{info, warn};
use orbit_migrations::version::table_prefix;
use orbit_server_config::DeploymentKind;
use orbit_utils::clickhouse::quote_sql_literal;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::{AuthorizedPath, DEFAULT_PATH_ACCESS_LEVEL};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use crate::active_schema::ActiveSchema;

const PATH_VISIBILITY_DICT: &str = "gl_path_visibility_dict";
const REFRESH_INTERVAL: Duration = Duration::from_secs(15);
const REFRESH_TIMEOUT: Duration = Duration::from_secs(10);

const CAPABILITY_GROUP: i64 = 1 << 0;
const CAPABILITY_PROJECT: i64 = 1 << 1;
const CAPABILITY_CODE: i64 = 1 << 2;

pub const MAX_EXACT_PATHS_BEFORE_MEMBERSHIPS_ONLY: usize = 50_000;

#[derive(Default)]
pub struct PathVisibilityCache {
    visible: RwLock<Arc<[AuthorizedPath]>>,
    over_budget: AtomicBool,
}

fn exact_scopes(capability_mask: i64) -> Vec<InternalVisibility> {
    [
        (CAPABILITY_GROUP, InternalVisibility::Group),
        (CAPABILITY_PROJECT, InternalVisibility::Project),
        (CAPABILITY_CODE, InternalVisibility::Code),
    ]
    .into_iter()
    .filter(|(bit, _)| capability_mask & bit != 0)
    .map(|(_, scope)| scope)
    .collect()
}

impl PathVisibilityCache {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    pub fn visible_paths(&self) -> Arc<[AuthorizedPath]> {
        Arc::clone(&self.visible.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn replace(&self, rows: Vec<(String, i64)>) -> usize {
        let paths: Vec<AuthorizedPath> = rows
            .into_iter()
            .filter_map(|(path, capability_mask)| {
                let scopes = exact_scopes(capability_mask);
                let path = TraversalPath::from(path);
                (!scopes.is_empty() && path.is_valid_any_depth())
                    .then(|| AuthorizedPath::exact(path, DEFAULT_PATH_ACCESS_LEVEL, scopes))
            })
            .collect();
        if paths.len() > MAX_EXACT_PATHS_BEFORE_MEMBERSHIPS_ONLY {
            if !self.over_budget.swap(true, Ordering::Relaxed) {
                warn!(
                    safe(ROW_COUNT) = paths.len(),
                    safe(LIMIT) = MAX_EXACT_PATHS_BEFORE_MEMBERSHIPS_ONLY,
                    "visible path count exceeds the budget; using memberships only"
                );
            }
            self.clear();
            return 0;
        }
        self.over_budget.store(false, Ordering::Relaxed);
        let granted = paths.len();
        *self.visible.write().unwrap_or_else(|e| e.into_inner()) = paths.into();
        granted
    }

    fn clear(&self) {
        *self.visible.write().unwrap_or_else(|e| e.into_inner()) = Arc::from([]);
    }

    pub fn spawn_refresh(
        cache: Arc<Self>,
        graph: Arc<ArrowClickHouseClient>,
        active_schema: Arc<ActiveSchema>,
        deployment_kind: DeploymentKind,
        shutdown: CancellationToken,
    ) {
        if deployment_kind == DeploymentKind::Com {
            return;
        }
        tokio::spawn(async move {
            let mut failing = false;
            loop {
                let result = match active_schema.snapshot() {
                    Ok(schema) => cache.refresh(&graph, schema.migration_version).await,
                    Err(status) => {
                        cache.clear();
                        Err(status.message().to_string())
                    }
                };
                match result {
                    Ok(granted_count) => {
                        info!(
                            safe(ROW_COUNT) = granted_count,
                            "path visibility cache refreshed"
                        );
                        failing = false;
                    }
                    Err(error) if !failing => {
                        warn!(
                            safe(ERROR_TYPE) = "path_visibility_refresh",
                            expanded(ERROR_MESSAGE) = %error,
                            "path visibility refresh failed; using memberships only"
                        );
                        failing = true;
                    }
                    Err(_) => {}
                }
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = sleep(REFRESH_INTERVAL) => {}
                }
            }
        });
    }

    pub async fn refresh(
        &self,
        graph: &ArrowClickHouseClient,
        version: u32,
    ) -> Result<usize, String> {
        let fetched = timeout(REFRESH_TIMEOUT, fetch(graph, version))
            .await
            .unwrap_or_else(|_| Err("path visibility fetch timed out".to_string()));
        match fetched {
            Ok(rows) => Ok(self.replace(rows)),
            Err(error) => {
                self.clear();
                Err(error)
            }
        }
    }
}

async fn fetch(graph: &ArrowClickHouseClient, version: u32) -> Result<Vec<(String, i64)>, String> {
    let dict = quote_sql_literal(&format!("{}{PATH_VISIBILITY_DICT}", table_prefix(version)));
    let sql = format!("SELECT traversal_path, capability_mask FROM dictionary({dict})");
    let batches = graph
        .query(&sql)
        .fetch_arrow()
        .await
        .map_err(|e| e.to_string())?;
    let paths = String::extract_column(&batches, 0).map_err(|e| e.to_string())?;
    let masks = i64::extract_column(&batches, 1).map_err(|e| e.to_string())?;
    Ok(paths.into_iter().zip(masks).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replace_keeps_valid_visible_rows_as_exact_grants() {
        let cache = PathVisibilityCache::new();
        assert!(cache.visible_paths().is_empty());

        cache.replace(vec![
            ("1/100/".into(), 1),
            ("1/100/200/".into(), 6),
            ("1/300/".into(), 0),
            ("not-a-path".into(), 1),
        ]);

        let paths = cache.visible_paths();
        let granted: Vec<_> = paths.iter().map(|p| p.path.as_str()).collect();
        assert_eq!(granted, ["1/100/", "1/100/200/"]);
        assert_eq!(paths[0].exact_scopes, [InternalVisibility::Group]);
        assert_eq!(
            paths[1].exact_scopes,
            [InternalVisibility::Project, InternalVisibility::Code]
        );
        assert!(
            paths
                .iter()
                .all(|p| p.match_kind == query_engine::compiler::PathMatch::Exact)
        );

        cache.clear();
        assert!(cache.visible_paths().is_empty());
    }

    #[test]
    fn replace_grants_nothing_when_over_budget() {
        let cache = PathVisibilityCache::new();
        let rows = |count: usize| -> Vec<(String, i64)> {
            (0..count).map(|id| (format!("1/100/{id}/"), 2)).collect()
        };

        cache.replace(rows(MAX_EXACT_PATHS_BEFORE_MEMBERSHIPS_ONLY));
        assert_eq!(
            cache.visible_paths().len(),
            MAX_EXACT_PATHS_BEFORE_MEMBERSHIPS_ONLY
        );

        cache.replace(rows(MAX_EXACT_PATHS_BEFORE_MEMBERSHIPS_ONLY + 1));
        assert!(cache.visible_paths().is_empty());
    }
}
