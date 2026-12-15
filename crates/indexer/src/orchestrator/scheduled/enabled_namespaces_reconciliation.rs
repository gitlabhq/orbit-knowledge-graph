use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use clickhouse_client::FromArrowColumn;
use orbit_log_fields::{debug, warn};
use orbit_migrations::schema::DictionaryCredentials;
use orbit_server_config::ScheduleConfiguration;

use crate::clickhouse::ArrowClickHouseClient;
use crate::orchestrator::dispatch::enabled_namespaces::ENABLED_NAMESPACE_TABLE;
use crate::orchestrator::scheduled::{ScheduledTask, TaskError};
use crate::retry::{Backoff, LocalRetry, Step, drive};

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

pub(crate) async fn mirror_enabled_namespaces(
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

fn diff_enabled_namespaces(
    datalake_rows: impl IntoIterator<Item = (i64, bool, i64)>,
    current_by_id: &HashMap<i64, (bool, i64)>,
) -> Vec<(i64, bool, i64)> {
    datalake_rows
        .into_iter()
        .filter(
            |&(id, enabled, version_micros)| match current_by_id.get(&id) {
                None => true,
                Some(&(cur_enabled, cur_version)) => {
                    version_micros > cur_version
                        || (version_micros == cur_version && enabled != cur_enabled)
                }
            },
        )
        .collect()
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
    let datalake_rows = ids
        .into_iter()
        .zip(flags.into_iter().map(|flag| flag != 0))
        .zip(versions)
        .map(|((id, enabled), version_micros)| (id, enabled, version_micros));
    let changes = diff_enabled_namespaces(datalake_rows, &current_by_id);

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
            orbit_migrations::execute::replace_query_dictionaries(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_emits_new_newer_and_same_version_flips_while_skipping_stale_and_unchanged() {
        let current = HashMap::from([
            (1, (true, 100)),
            (2, (true, 100)),
            (3, (false, 200)),
            (4, (true, 100)),
        ]);
        let datalake = vec![
            (1, true, 100),
            (2, false, 100),
            (3, true, 150),
            (4, false, 200),
            (5, true, 50),
        ];

        assert_eq!(
            diff_enabled_namespaces(datalake, &current),
            vec![(2, false, 100), (4, false, 200), (5, true, 50)]
        );
    }
}
