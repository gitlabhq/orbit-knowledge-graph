use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use clickhouse_client::FromArrowColumn;
use ontology::pipelines::PipelineDescriptor;
use ontology::{EtlScope, ReindexSource};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Histogram, ObservableGauge};
use orbit_migrations::catalog::OntologyCatalog;
use orbit_migrations::version::read_active_version;
use orbit_observability::indexer::sdlc;
use orbit_server_config::{NamespaceFreshnessConfig, ScheduleConfiguration};
use parking_lot::Mutex;

use super::datalake::render_change_query;
use crate::checkpoint::{
    Checkpoint, CheckpointStore, ClickHouseCheckpointStore, GLOBAL_SCOPE_KEY, NAMESPACE_KEY_PREFIX,
    namespace_position_key,
};
use crate::clickhouse::{ArrowClickHouseClient, TIMESTAMP_FORMAT};
use crate::orchestrator::dispatch::enabled_namespaces::{
    ENABLED_NAMESPACE_TABLE, ROOT_NAMESPACE_ALLOWLIST_PARAM, resolved_enabled_namespaces_sql,
};
use crate::orchestrator::scheduled::{ScheduledTask, ScheduledTaskMetrics, TaskError};

const SWEEP_MARGIN: TimeDelta = TimeDelta::minutes(15);

const FRESHNESS_QUERY_SQL: &str = r#"SELECT root_path, target, max(watermark) AS latest
FROM changed
WHERE root_path IN (SELECT traversal_path FROM enabled)
GROUP BY root_path, target"#;

pub const EXISTING_TABLES_SQL: &str = "SELECT name FROM system.tables \
WHERE database = currentDatabase() AND name IN {tables:Array(String)}";

static ENABLED_ROOTS_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT enabled.root_namespace_id, enabled.traversal_path, enrolled.enabled_at \
FROM ({}) AS enabled \
INNER JOIN (SELECT root_namespace_id, max(created_at) AS enabled_at \
FROM {ENABLED_NAMESPACE_TABLE} GROUP BY root_namespace_id) AS enrolled \
ON enabled.root_namespace_id = enrolled.root_namespace_id",
        resolved_enabled_namespaces_sql()
    )
});

pub struct NamespaceFreshness {
    graph: ArrowClickHouseClient,
    datalake: ArrowClickHouseClient,
    catalog: OntologyCatalog,
    scan_window: TimeDelta,
    lag: Histogram<f64>,
    oldest_sync: Arc<Mutex<Vec<(String, i64)>>>,
    _oldest_sync_gauge: ObservableGauge<i64>,
    metrics: ScheduledTaskMetrics,
    config: NamespaceFreshnessConfig,
    root_namespace_allowlist: Vec<i64>,
}

struct Root {
    checkpoint_prefix: String,
    path: String,
    enabled_at: DateTime<Utc>,
}

type LatestChanges = HashMap<String, HashMap<String, DateTime<Utc>>>;

struct SyncState {
    now: DateTime<Utc>,
    scanned_from: DateTime<Utc>,
    roots: Vec<Root>,
    checkpoints: HashMap<String, Checkpoint>,
    changes: LatestChanges,
}

impl NamespaceFreshness {
    pub fn new(
        graph: ArrowClickHouseClient,
        datalake: ArrowClickHouseClient,
        catalog: OntologyCatalog,
        config: NamespaceFreshnessConfig,
        sweep_interval_secs: u64,
        root_namespace_allowlist: Vec<i64>,
    ) -> Self {
        let sweep_interval = TimeDelta::seconds(sweep_interval_secs.try_into().unwrap_or(i64::MAX));
        let meter = orbit_observability::meter();
        let oldest_sync: Arc<Mutex<Vec<(String, i64)>>> = Arc::default();
        let reported = Arc::clone(&oldest_sync);
        let oldest_sync_gauge =
            sdlc::FRESHNESS_OLDEST_SYNC.build_observable_gauge_i64(&meter, move |observer| {
                for (plan, timestamp) in reported.lock().iter() {
                    observer.observe(
                        *timestamp,
                        &[KeyValue::new(sdlc::labels::ENTITY, plan.clone())],
                    );
                }
            });
        Self {
            graph,
            datalake,
            catalog,
            scan_window: sweep_interval + SWEEP_MARGIN,
            lag: sdlc::FRESHNESS_LAG.build_histogram_f64(&meter),
            oldest_sync,
            _oldest_sync_gauge: oldest_sync_gauge,
            metrics: ScheduledTaskMetrics::new(),
            config,
            root_namespace_allowlist,
        }
    }

    async fn enabled_roots(&self) -> Result<Vec<Root>, TaskError> {
        let batches = self
            .datalake
            .query(&ENABLED_ROOTS_SQL)
            .param(
                ROOT_NAMESPACE_ALLOWLIST_PARAM,
                &self.root_namespace_allowlist,
            )
            .fetch_arrow()
            .await
            .map_err(TaskError::new)?;
        let ids = i64::extract_column(&batches, 0).map_err(TaskError::new)?;
        let paths = String::extract_column(&batches, 1).map_err(TaskError::new)?;
        let enabled_ats = DateTime::<Utc>::extract_column(&batches, 2).map_err(TaskError::new)?;

        Ok(ids
            .into_iter()
            .zip(paths)
            .zip(enabled_ats)
            .map(|((id, path), enabled_at)| Root {
                checkpoint_prefix: namespace_position_key(id),
                path,
                enabled_at,
            })
            .collect())
    }

    async fn existing_sources(
        &self,
        ontology: &ontology::Ontology,
    ) -> Result<BTreeSet<ReindexSource>, TaskError> {
        let sources = ontology.reindex_sources();
        let tables: BTreeSet<&str> = sources.iter().map(|source| source.table.as_str()).collect();
        let batches = self
            .datalake
            .query(EXISTING_TABLES_SQL)
            .param("tables", &tables)
            .fetch_arrow()
            .await
            .map_err(TaskError::new)?;
        let existing: HashSet<String> = String::extract_column(&batches, 0)
            .map_err(TaskError::new)?
            .into_iter()
            .collect();
        Ok(sources
            .into_iter()
            .filter(|source| existing.contains(&source.table))
            .collect())
    }

    async fn latest_changes(
        &self,
        ontology: &ontology::Ontology,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<LatestChanges, TaskError> {
        let sources = self.existing_sources(ontology).await?;
        if sources.is_empty() {
            return Ok(LatestChanges::new());
        }
        let batches = self
            .datalake
            .query(&render_change_query(FRESHNESS_QUERY_SQL, &sources))
            .param("lower", from.format(TIMESTAMP_FORMAT).to_string())
            .param("upper", to.format(TIMESTAMP_FORMAT).to_string())
            .param(
                ROOT_NAMESPACE_ALLOWLIST_PARAM,
                &self.root_namespace_allowlist,
            )
            .fetch_arrow()
            .await
            .map_err(TaskError::new)?;
        let paths = String::extract_column(&batches, 0).map_err(TaskError::new)?;
        let targets = String::extract_column(&batches, 1).map_err(TaskError::new)?;
        let latest = DateTime::<Utc>::extract_column(&batches, 2).map_err(TaskError::new)?;

        let mut changes = LatestChanges::new();
        for ((path, target), latest) in paths.into_iter().zip(targets).zip(latest) {
            changes.entry(path).or_default().insert(target, latest);
        }
        Ok(changes)
    }
}

#[async_trait]
impl ScheduledTask for NamespaceFreshness {
    fn name(&self) -> &str {
        "namespace_freshness"
    }

    fn schedule(&self) -> &ScheduleConfiguration {
        &self.config.schedule
    }

    async fn run(&self) -> Result<(), TaskError> {
        let start = Instant::now();
        let result = self.record_lag().await;
        let outcome = if result.is_ok() { "success" } else { "error" };
        self.metrics
            .record_run(self.name(), outcome, start.elapsed().as_secs_f64());
        result
    }
}

impl NamespaceFreshness {
    async fn record_lag(&self) -> Result<(), TaskError> {
        let Some(version) = read_active_version(&self.graph)
            .await
            .map_err(TaskError::new)?
        else {
            return Ok(());
        };
        let ontology = self
            .catalog
            .load(version)
            .await
            .map_err(TaskError::new)?
            .load_ontology()
            .map_err(TaskError::new)?;
        let checkpoint_store =
            ClickHouseCheckpointStore::for_version(Arc::new(self.graph.clone()), version);
        let global_prefix = format!("{GLOBAL_SCOPE_KEY}.");
        let now = Utc::now();
        let scanned_from = now - self.scan_window;
        let (namespace_checkpoints, global_checkpoints, roots, changes) = tokio::try_join!(
            load_checkpoints(&checkpoint_store, NAMESPACE_KEY_PREFIX),
            load_checkpoints(&checkpoint_store, &global_prefix),
            self.enabled_roots(),
            self.latest_changes(&ontology, scanned_from, now),
        )?;
        let state = SyncState {
            now,
            scanned_from,
            roots,
            checkpoints: namespace_checkpoints
                .into_iter()
                .chain(global_checkpoints)
                .collect(),
            changes,
        };

        let mut oldest_sync = Vec::new();
        for plan in ontology.pipeline_descriptors() {
            let synced_until = match plan.scope {
                EtlScope::Namespaced => self.record_plan_lag(&plan, &state),
                EtlScope::Global => global_synced_until(&plan, &state),
            };
            if let Some(synced_until) = synced_until {
                oldest_sync.push((plan.name, synced_until.timestamp()));
            }
        }
        *self.oldest_sync.lock() = oldest_sync;
        Ok(())
    }

    fn record_plan_lag(
        &self,
        plan: &PipelineDescriptor,
        state: &SyncState,
    ) -> Option<DateTime<Utc>> {
        if state.roots.is_empty() {
            return None;
        }
        let labels = [KeyValue::new(sdlc::labels::ENTITY, plan.name.clone())];
        let mut most_behind = TimeDelta::zero();
        for root in &state.roots {
            let key = format!("{}.{}", root.checkpoint_prefix, plan.name);
            let synced = state
                .checkpoints
                .get(&key)
                .and_then(Checkpoint::fresh_until);
            let latest_change = state
                .changes
                .get(&root.path)
                .and_then(|targets| targets.get(&plan.entity))
                .copied();
            let behind = lag(
                state.now,
                state.scanned_from,
                root.enabled_at,
                synced,
                latest_change,
            );
            self.lag.record(behind.as_seconds_f64(), &labels);
            most_behind = most_behind.max(behind);
        }
        Some(state.now - most_behind)
    }
}

async fn load_checkpoints(
    store: &ClickHouseCheckpointStore,
    prefix: &str,
) -> Result<Vec<(String, Checkpoint)>, TaskError> {
    store.load_by_prefix(prefix).await.map_err(TaskError::new)
}

fn global_synced_until(plan: &PipelineDescriptor, state: &SyncState) -> Option<DateTime<Utc>> {
    let key = format!("{GLOBAL_SCOPE_KEY}.{}", plan.name);
    state
        .checkpoints
        .get(&key)
        .and_then(Checkpoint::fresh_until)
}

fn lag(
    now: DateTime<Utc>,
    scanned_from: DateTime<Utc>,
    enabled_at: DateTime<Utc>,
    synced: Option<DateTime<Utc>>,
    latest_change: Option<DateTime<Utc>>,
) -> TimeDelta {
    let Some(synced) = synced else {
        return now - enabled_at;
    };
    let pending = latest_change.is_some_and(|latest| latest > synced);
    if synced < scanned_from || pending {
        return now - synced;
    }
    TimeDelta::zero()
}
