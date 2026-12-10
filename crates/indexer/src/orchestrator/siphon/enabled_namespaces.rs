use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use clickhouse_client::FromArrowColumn;
use orbit_log_fields::{debug, warn};
use orbit_migrations::schema::DictionaryCredentials;
use orbit_server_config::ScheduleConfiguration;
use siphon_proto::LogicalReplicationEvents;
use siphon_proto::replication_event::Operation;

use crate::clickhouse::ArrowClickHouseClient;
use crate::orchestrator::dispatch::{
    CodeBackfill, NamespaceDispatchRequest, NamespaceIndexingDispatch,
    enabled_namespaces::{ENABLED_NAMESPACE_TABLE, resolved_paths_for_namespace_ids_sql},
};
use crate::orchestrator::scheduled::{ScheduledTask, TaskError};
use crate::orchestrator::siphon::decoder::ColumnExtractor;
use crate::orchestrator::siphon::route::{CdcContext, Route, RouteOutcome};
use crate::orchestrator::siphon::subjects;
use crate::retry::{Backoff, LocalRetry, Step, drive};
use orbit_utils::traversal_path::TraversalPath;

const MIRROR_ENABLED_NAMESPACES_SQL: &str = "\
INSERT INTO enabled_namespaces (root_namespace_id, enabled, _version) \
SELECT pair.1, pair.2, fromUnixTimestamp64Micro(pair.3, 'UTC') \
FROM (SELECT arrayJoin(arrayZip({ids:Array(Int64)}, {enabled:Array(Bool)}, {versions:Array(Int64)})) AS pair)";

const CURRENT_MIRROR_STATE_SQL: &str = "\
SELECT root_namespace_id, \
       toInt64(argMax(enabled, _version)) AS enabled, \
       toInt64(toUnixTimestamp64Micro(max(_version))) AS version_micros \
FROM enabled_namespaces \
GROUP BY root_namespace_id";

const RECONCILE_BATCH_SIZE: usize = 5_000;
const STARTUP_RECONCILE_RETRY: LocalRetry = LocalRetry {
    backoff: Backoff::Fixed(&[Duration::from_secs(1), Duration::from_secs(2)]),
    max_attempts: 3,
};

static RECONCILE_ENABLED_NAMESPACES_SQL: LazyLock<String> = LazyLock::new(|| {
    let version = ontology::siphon_version_column();
    let deleted = ontology::siphon_deleted_column();
    format!(
        "SELECT root_namespace_id, \
                toInt64(max(if(is_deleted = false, 1, 0))) AS enabled, \
                toInt64(toUnixTimestamp64Micro(max(max_version))) AS version_micros \
         FROM ( \
             SELECT root_namespace_id, id, \
                    argMax({deleted}, {version}) AS is_deleted, \
                    max({version}) AS max_version \
             FROM {ENABLED_NAMESPACE_TABLE} \
             GROUP BY root_namespace_id, id \
         ) \
         GROUP BY root_namespace_id"
    )
});

pub struct EnabledNamespacesRoute {
    namespace_indexing: NamespaceIndexingDispatch,
    code_backfill: Arc<CodeBackfill>,
    datalake: ArrowClickHouseClient,
    graph: ArrowClickHouseClient,
}

impl EnabledNamespacesRoute {
    pub fn new(
        namespace_indexing: NamespaceIndexingDispatch,
        code_backfill: Arc<CodeBackfill>,
        datalake: ArrowClickHouseClient,
        graph: ArrowClickHouseClient,
    ) -> Self {
        Self {
            namespace_indexing,
            code_backfill,
            datalake,
            graph,
        }
    }
}

#[async_trait]
impl Route for EnabledNamespacesRoute {
    fn source_table(&self) -> &str {
        subjects::KNOWLEDGE_GRAPH_ENABLED_NAMESPACES
    }

    async fn dispatch(
        &self,
        ctx: &CdcContext,
        events: &[LogicalReplicationEvents],
    ) -> Result<RouteOutcome, TaskError> {
        let now_micros = chrono::Utc::now().timestamp_micros();
        let changes = enabled_namespace_changes(events, now_micros);

        let ids: Vec<i64> = changes
            .iter()
            .filter_map(|&(id, enabled, _)| enabled.then_some(id))
            .collect();
        let enabled = lookup_paths(&self.datalake, &ids).await?;

        let sdlc_requests: Vec<NamespaceDispatchRequest> = enabled
            .iter()
            .map(|(namespace_id, traversal_path)| NamespaceDispatchRequest {
                namespace_id: *namespace_id,
                traversal_path: traversal_path.clone(),
                targets: Vec::new(),
            })
            .collect();
        let sdlc = self
            .namespace_indexing
            .dispatch_for_namespaces(&sdlc_requests, chrono::Utc::now(), ctx.campaign_id.clone())
            .await?;
        let code = self
            .code_backfill
            .dispatch_for_namespaces(&enabled, ctx.dispatch_id)
            .await?;
        mirror_enabled_namespaces(&self.graph, &changes).await?;
        Ok(RouteOutcome {
            dispatched: sdlc.dispatched + code.dispatched,
            skipped: sdlc.skipped + code.skipped,
        })
    }
}

pub async fn reconcile_enabled_namespaces(
    datalake: &ArrowClickHouseClient,
    graph: &ArrowClickHouseClient,
) -> Result<usize, TaskError> {
    let (datalake_batches, current_batches) = tokio::try_join!(
        datalake
            .query(&RECONCILE_ENABLED_NAMESPACES_SQL)
            .fetch_arrow(),
        graph.query(CURRENT_MIRROR_STATE_SQL).fetch_arrow(),
    )
    .map_err(TaskError::new)?;

    let current_ids = i64::extract_column(&current_batches, 0).map_err(TaskError::new)?;
    let current_flags = i64::extract_column(&current_batches, 1).map_err(TaskError::new)?;
    let current_versions = i64::extract_column(&current_batches, 2).map_err(TaskError::new)?;
    let current_by_id: HashMap<i64, (bool, i64)> = current_ids
        .into_iter()
        .zip(current_flags.into_iter().map(|flag| flag != 0))
        .zip(current_versions)
        .map(|((id, enabled), version_micros)| (id, (enabled, version_micros)))
        .collect();

    let ids = i64::extract_column(&datalake_batches, 0).map_err(TaskError::new)?;
    let flags = i64::extract_column(&datalake_batches, 1).map_err(TaskError::new)?;
    let versions = i64::extract_column(&datalake_batches, 2).map_err(TaskError::new)?;
    let changes: Vec<(i64, bool, i64)> = ids
        .into_iter()
        .zip(flags.into_iter().map(|flag| flag != 0))
        .zip(versions)
        .map(|((id, enabled), version_micros)| (id, enabled, version_micros))
        .filter(
            |&(id, enabled, version_micros)| match current_by_id.get(&id) {
                None => true,
                Some(&(cur_enabled, cur_version)) => {
                    version_micros > cur_version
                        || (version_micros == cur_version && enabled != cur_enabled)
                }
            },
        )
        .collect();

    for chunk in changes.chunks(RECONCILE_BATCH_SIZE) {
        mirror_enabled_namespaces(graph, chunk).await?;
    }

    Ok(changes.len())
}

pub async fn reconcile_enabled_namespaces_with_retry(
    datalake: &ArrowClickHouseClient,
    graph: &ArrowClickHouseClient,
) -> Result<usize, TaskError> {
    drive(&STARTUP_RECONCILE_RETRY, |attempt| async move {
        match reconcile_enabled_namespaces(datalake, graph).await {
            Ok(count) => Step::Done(count),
            Err(error) => {
                warn!(
                    safe(ATTEMPT) = attempt + 1,
                    safe(ERROR_TYPE) = "enabled_namespaces_reconcile",
                    expanded(ERROR_MESSAGE) = %error,
                    "enabled_namespaces startup reconciliation attempt failed"
                );
                STARTUP_RECONCILE_RETRY.retry_or_give_up(attempt, (), error)
            }
        }
    })
    .await
}

pub struct EnabledNamespacesReconciler {
    datalake: ArrowClickHouseClient,
    graph: ArrowClickHouseClient,
    ontology: Arc<ontology::Ontology>,
    dictionary_credentials: DictionaryCredentials,
    schedule: ScheduleConfiguration,
    dictionary_ensured: AtomicBool,
}

impl EnabledNamespacesReconciler {
    pub fn new(
        datalake: ArrowClickHouseClient,
        graph: ArrowClickHouseClient,
        ontology: Arc<ontology::Ontology>,
        dictionary_credentials: DictionaryCredentials,
        schedule: ScheduleConfiguration,
        dictionary_ensured: bool,
    ) -> Self {
        Self {
            datalake,
            graph,
            ontology,
            dictionary_credentials,
            schedule,
            dictionary_ensured: AtomicBool::new(dictionary_ensured),
        }
    }
}

#[async_trait]
impl ScheduledTask for EnabledNamespacesReconciler {
    fn name(&self) -> &str {
        "enabled_namespaces_reconcile"
    }

    fn schedule(&self) -> &ScheduleConfiguration {
        &self.schedule
    }

    async fn run(&self) -> Result<(), TaskError> {
        let count = reconcile_enabled_namespaces(&self.datalake, &self.graph).await?;
        if !self.dictionary_ensured.load(Ordering::Acquire)
            && let Some(active_version) = crate::schema::version::read_active_version(&self.graph)
                .await
                .map_err(TaskError::new)?
        {
            orbit_migrations::internal_visibility::ensure_path_visibility_dictionary(
                &self.graph,
                &self.ontology,
                &self.dictionary_credentials,
                active_version,
            )
            .await
            .map_err(TaskError::new)?;
            self.dictionary_ensured.store(true, Ordering::Release);
        }
        debug!(
            safe(COUNT) = count,
            "reconciled enabled_namespaces mirror from datalake"
        );
        Ok(())
    }
}

fn enabled_namespace_changes(
    events: &[LogicalReplicationEvents],
    fallback_now_micros: i64,
) -> Vec<(i64, bool, i64)> {
    let mut state_by_id: BTreeMap<i64, (bool, i64)> = BTreeMap::new();

    for batch in events {
        let extractor = ColumnExtractor::new(batch);
        for event in &batch.events {
            let (enabled, version_micros) = if event.operation == Operation::Insert as i32
                || event.operation == Operation::InitialSnapshot as i32
                || event.operation == Operation::Update as i32
            {
                let version = extractor
                    .get_timestamp_micros(event, "updated_at")
                    .or_else(|| extractor.get_timestamp_micros(event, "created_at"))
                    .unwrap_or(fallback_now_micros);
                (true, version)
            } else if event.operation == Operation::Delete as i32 {
                (false, fallback_now_micros)
            } else {
                continue;
            };
            match extractor.get_i64(event, "root_namespace_id") {
                Some(id) => {
                    state_by_id.insert(id, (enabled, version_micros));
                }
                None => warn!("failed to extract root_namespace_id, skipping"),
            }
        }
    }

    state_by_id
        .into_iter()
        .map(|(id, (enabled, version_micros))| (id, enabled, version_micros))
        .collect()
}

async fn mirror_enabled_namespaces(
    graph: &ArrowClickHouseClient,
    changes: &[(i64, bool, i64)],
) -> Result<(), TaskError> {
    if changes.is_empty() {
        return Ok(());
    }
    let ids: Vec<i64> = changes.iter().map(|&(id, _, _)| id).collect();
    let enabled: Vec<bool> = changes.iter().map(|&(_, enabled, _)| enabled).collect();
    let versions: Vec<i64> = changes.iter().map(|&(_, _, version)| version).collect();
    graph
        .query(MIRROR_ENABLED_NAMESPACES_SQL)
        .param("ids", ids)
        .param("enabled", enabled)
        .param("versions", versions)
        .execute()
        .await
        .map_err(TaskError::new)
}

async fn lookup_paths(
    datalake: &ArrowClickHouseClient,
    namespace_ids: &[i64],
) -> Result<Vec<(i64, TraversalPath)>, TaskError> {
    if namespace_ids.is_empty() {
        return Ok(Vec::new());
    }

    let batches = datalake
        .query(resolved_paths_for_namespace_ids_sql())
        .param("ids", namespace_ids.to_vec())
        .fetch_arrow()
        .await
        .map_err(TaskError::new)?;

    let ids = i64::extract_column(&batches, 0).map_err(TaskError::new)?;
    let paths = String::extract_column(&batches, 1).map_err(TaskError::new)?;
    let found: Vec<(i64, TraversalPath)> = ids
        .into_iter()
        .zip(paths.into_iter().map(TraversalPath::new_unchecked))
        .collect();

    if found.len() < namespace_ids.len() {
        warn!(
            safe(COUNT) = namespace_ids.len(),
            safe(SKIPPED_COUNT) = namespace_ids.len() - found.len(),
            "enabled namespaces without a live top-level traversal path; \
             the sweep picks up any that become resolvable"
        );
    }

    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::code::test_helpers::{EventBuilder, build_replication_events_for_table};
    use crate::orchestrator::siphon::decoder::decode_logical_replication_events;

    const FALLBACK_NOW_MICROS: i64 = 2_000_000_000_000_000;

    fn enabled_namespace_event(root_namespace_id: i64) -> EventBuilder {
        EventBuilder::new().with_i64("root_namespace_id", root_namespace_id)
    }

    fn decode(
        events: Vec<(Vec<String>, siphon_proto::ReplicationEvent)>,
    ) -> LogicalReplicationEvents {
        let payload =
            build_replication_events_for_table("knowledge_graph_enabled_namespaces", events);
        decode_logical_replication_events(&payload).unwrap()
    }

    #[test]
    fn extracts_and_dedups_ids_from_insert_events() {
        let decoded = decode(vec![
            enabled_namespace_event(200).build(),
            enabled_namespace_event(100).build(),
            enabled_namespace_event(100).build(),
        ]);

        let changes =
            enabled_namespace_changes(std::slice::from_ref(&decoded), FALLBACK_NOW_MICROS);

        assert_eq!(
            changes,
            vec![
                (100, true, FALLBACK_NOW_MICROS),
                (200, true, FALLBACK_NOW_MICROS)
            ]
        );
    }

    #[test]
    fn marks_delete_events_as_disabled() {
        let decoded = decode(vec![
            enabled_namespace_event(100)
                .with_operation(Operation::Delete as i32)
                .build(),
        ]);

        assert_eq!(
            enabled_namespace_changes(std::slice::from_ref(&decoded), FALLBACK_NOW_MICROS),
            vec![(100, false, FALLBACK_NOW_MICROS)]
        );
    }

    #[test]
    fn latest_operation_in_batch_wins() {
        let decoded = decode(vec![
            enabled_namespace_event(100).build(),
            enabled_namespace_event(100)
                .with_operation(Operation::Delete as i32)
                .build(),
            enabled_namespace_event(200)
                .with_operation(Operation::Delete as i32)
                .build(),
            enabled_namespace_event(200).build(),
        ]);

        assert_eq!(
            enabled_namespace_changes(std::slice::from_ref(&decoded), FALLBACK_NOW_MICROS),
            vec![
                (100, false, FALLBACK_NOW_MICROS),
                (200, true, FALLBACK_NOW_MICROS)
            ]
        );
    }

    #[test]
    fn extracts_ids_from_snapshot_and_update_events() {
        let decoded = decode(vec![
            enabled_namespace_event(300)
                .with_operation(Operation::InitialSnapshot as i32)
                .build(),
            enabled_namespace_event(400)
                .with_operation(Operation::Update as i32)
                .build(),
        ]);

        let changes =
            enabled_namespace_changes(std::slice::from_ref(&decoded), FALLBACK_NOW_MICROS);

        assert_eq!(
            changes,
            vec![
                (300, true, FALLBACK_NOW_MICROS),
                (400, true, FALLBACK_NOW_MICROS)
            ]
        );
    }

    #[test]
    fn replayed_insert_uses_event_updated_at_instead_of_redelivery_wall_clock() {
        use siphon_proto::replication_event::Column;
        use siphon_proto::{ReplicationEvent, Value, value};

        let event_ts_seconds: i64 = 1_767_225_600;
        let event_ts_micros = event_ts_seconds * 1_000_000;
        let event = ReplicationEvent {
            operation: Operation::Insert as i32,
            columns: vec![
                Column {
                    column_index: 0,
                    value: Some(Value {
                        value: Some(value::Value::Int64Value(100)),
                    }),
                },
                Column {
                    column_index: 1,
                    value: Some(Value {
                        value: Some(value::Value::TimestampValue(prost_types::Timestamp {
                            seconds: event_ts_seconds,
                            nanos: 0,
                        })),
                    }),
                },
            ],
        };
        let batch = LogicalReplicationEvents {
            event: 1,
            table: "knowledge_graph_enabled_namespaces".to_string(),
            schema: "public".to_string(),
            application_identifier: "test".to_string(),
            events: vec![event],
            columns: vec!["root_namespace_id".to_string(), "updated_at".to_string()],
            version_hash: 0,
        };

        let redelivery_now_micros = event_ts_micros + 60_000_000;
        let changes = enabled_namespace_changes(&[batch], redelivery_now_micros);

        assert_eq!(changes, vec![(100, true, event_ts_micros)]);
        assert!(changes[0].2 < redelivery_now_micros);
    }

    #[test]
    fn no_events_produce_no_changes() {
        assert!(enabled_namespace_changes(&[], FALLBACK_NOW_MICROS).is_empty());
    }
}
