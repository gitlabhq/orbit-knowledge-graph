use std::convert::Infallible;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::anyhow;
use clickhouse_client::ArrowClickHouseClient;
use futures::TryStreamExt;
use named_queries::{Language, NamedQueries, NamedQuery};
use ontology::Ontology;
use ontology::archive::OntologyArchive;
use ontology::introspection::{IntrospectionScope, build_relationship_patterns};
use opentelemetry::KeyValue;
use orbit_log_fields::{info, warn};
use orbit_migrations::catalog::OntologyCatalog;
use orbit_migrations::internal_visibility::path_visibility_dict_name;
use orbit_migrations::schema::GraphSchema;
use orbit_migrations::version::{read_active_version, table_prefix, version_tables_complete};
use orbit_server_config::{AppConfig, DeploymentKind};
use orbit_utils::clickhouse::quote_sql_literal;
use query_engine::compiler::passes::internal_visibility::CAPABILITY_MASK_ATTR;
use query_engine::compiler::{validate_normalize, validate_normalize_gql};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tonic::Status;

#[derive(Default)]
pub struct ActiveSchema {
    installed: RwLock<Option<Arc<SchemaSnapshot>>>,
}

impl ActiveSchema {
    pub fn spawn(
        active: &Arc<Self>,
        graph: Arc<ArrowClickHouseClient>,
        embedded: OntologyArchive,
        catalog: OntologyCatalog,
        config: &AppConfig,
        shutdown: CancellationToken,
    ) {
        register_state_gauge(active);
        let loader = SnapshotLoader {
            graph,
            embedded,
            catalog,
            deployment_kind: config.analytics.deployment.kind,
        };
        let retry_backoff = Duration::from_secs(config.schema.version_poll_interval_secs);
        tokio::spawn(active.clone().follow(loader, retry_backoff, shutdown));
    }

    pub fn snapshot(&self) -> Result<Arc<SchemaSnapshot>, Status> {
        self.installed()
            .ok_or_else(|| Status::unavailable("Active schema is unavailable"))
    }

    #[cfg(any(test, feature = "testkit"))]
    pub fn pinned(ontology: Arc<Ontology>) -> Arc<Self> {
        Self::pinned_with_path_visibility_dict(ontology, false)
    }

    #[cfg(any(test, feature = "testkit"))]
    pub fn pinned_with_path_visibility_dict(
        ontology: Arc<Ontology>,
        path_visibility_dict_available: bool,
    ) -> Arc<Self> {
        let snapshot = SchemaSnapshot::new(
            *orbit_migrations::version::SCHEMA_VERSION,
            ontology,
            path_visibility_dict_available,
        )
        .expect("pinned schema snapshot must load");
        Arc::new(Self {
            installed: RwLock::new(Some(Arc::new(snapshot))),
        })
    }

    async fn follow(
        self: Arc<Self>,
        loader: SnapshotLoader,
        retry_backoff: Duration,
        shutdown: CancellationToken,
    ) {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                Err(error) = self.follow_active_version(&loader, retry_backoff) => {
                    warn!(
                        safe(ERROR_TYPE) = crate::expanded_logs::anyhow_error_type(&error),
                        expanded(ERROR_MESSAGE) = %error,
                        "active version watch lost; reopening"
                    );
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = sleep(retry_backoff) => {}
            }
        }
    }

    async fn follow_active_version(
        &self,
        loader: &SnapshotLoader,
        retry_backoff: Duration,
    ) -> anyhow::Result<Infallible> {
        let mut changes = loader.catalog.active_version_changes().await?;
        let mut target = match loader.active_version().await {
            Ok(version) => version,
            Err(error) => {
                warn!(
                    safe(ERROR_TYPE) = "active_version_read",
                    expanded(ERROR_MESSAGE) = %error,
                    "active version unknown; keeping the last installed snapshot"
                );
                self.installed().map(|snapshot| snapshot.migration_version)
            }
        };
        loop {
            let next_change = match self.install_version(loader, target).await {
                Ok(()) => {
                    if loader.should_probe_path_visibility_dict() {
                        tokio::select! {
                            change = changes.try_next() => change?,
                            _ = sleep(retry_backoff) => continue,
                        }
                    } else {
                        changes.try_next().await?
                    }
                }
                Err(error) => {
                    warn!(
                        safe(ERROR_TYPE) = "schema_install",
                        expanded(ERROR_MESSAGE) = %format_args!("{error:#}"),
                        "active schema unavailable; retrying"
                    );
                    tokio::select! {
                        change = changes.try_next() => change?,
                        _ = sleep(retry_backoff) => continue,
                    }
                }
            };
            target = next_change.ok_or_else(|| anyhow!("active version watch closed"))?;
        }
    }

    async fn install_version(
        &self,
        loader: &SnapshotLoader,
        version: Option<u32>,
    ) -> anyhow::Result<()> {
        let Some(version) = version else {
            self.install(None);
            return Ok(());
        };
        if let Some(current) = self.installed()
            && current.migration_version == version
        {
            if !loader.should_probe_path_visibility_dict() {
                return Ok(());
            }
            let available = loader.probe_path_visibility_dict(version).await;
            if available != current.path_visibility_dict_available {
                info!(
                    safe(MIGRATION_VERSION) = version,
                    safe(ENABLED) = available,
                    "path visibility dictionary availability changed"
                );
                self.install(Some(Arc::new(
                    current.with_path_visibility_dict_available(available),
                )));
            }
            return Ok(());
        }
        match loader.load(version).await {
            Ok(snapshot) => {
                self.install(Some(snapshot));
                Ok(())
            }
            Err(error) => {
                self.install(None);
                Err(error.context(format!("active ontology v{version} unavailable")))
            }
        }
    }

    fn installed(&self) -> Option<Arc<SchemaSnapshot>> {
        self.installed
            .read()
            .expect("active schema lock poisoned")
            .clone()
    }

    fn install(&self, snapshot: Option<Arc<SchemaSnapshot>>) {
        let next_version = snapshot.as_ref().map(|snapshot| snapshot.migration_version);
        let mut slot = self.installed.write().expect("active schema lock poisoned");
        let previous_version = slot.as_ref().map(|snapshot| snapshot.migration_version);
        *slot = snapshot;
        if next_version != previous_version {
            info!(
                safe(MIGRATION_VERSION) = next_version,
                "active schema changed"
            );
        }
    }
}

pub struct SchemaSnapshot {
    pub migration_version: u32,
    pub ontology: Arc<Ontology>,
    pub data_model: Arc<query_data_model::ClickHouseDataModel>,
    pub named_queries: Arc<NamedQueries>,
    pub relationship_patterns: String,
    pub path_visibility_dict_available: bool,
}

impl SchemaSnapshot {
    fn new(
        migration_version: u32,
        ontology: Arc<Ontology>,
        path_visibility_dict_available: bool,
    ) -> anyhow::Result<Self> {
        let data_model = query_engine::compiler::data_model::clickhouse(Arc::clone(&ontology))?;
        let mut named_queries = NamedQueries::load_embedded()?;
        named_queries.retain(|query| match fits_ontology(query, &ontology) {
            Ok(()) => true,
            Err(error) => {
                warn!(
                    safe(MIGRATION_VERSION) = migration_version,
                    safe(QUERY_NAME) = query.name.as_str(),
                    safe(ERROR_TYPE) = "query_validation",
                    expanded(ERROR_MESSAGE) = %error,
                    "named query unavailable in active schema"
                );
                false
            }
        });
        let relationship_patterns =
            build_relationship_patterns(&ontology, IntrospectionScope::All).join("\n");
        Ok(Self {
            migration_version,
            ontology,
            data_model,
            named_queries: Arc::new(named_queries),
            relationship_patterns,
            path_visibility_dict_available,
        })
    }

    fn with_path_visibility_dict_available(&self, available: bool) -> Self {
        Self {
            migration_version: self.migration_version,
            ontology: Arc::clone(&self.ontology),
            data_model: Arc::clone(&self.data_model),
            named_queries: Arc::clone(&self.named_queries),
            relationship_patterns: self.relationship_patterns.clone(),
            path_visibility_dict_available: available,
        }
    }
}

struct SnapshotLoader {
    graph: Arc<ArrowClickHouseClient>,
    embedded: OntologyArchive,
    catalog: OntologyCatalog,
    deployment_kind: DeploymentKind,
}

impl SnapshotLoader {
    fn should_probe_path_visibility_dict(&self) -> bool {
        self.deployment_kind != DeploymentKind::Com
    }

    async fn active_version(&self) -> anyhow::Result<Option<u32>> {
        match self.catalog.active_version().await? {
            Some(version) => Ok(Some(version)),
            None => Ok(read_active_version(&self.graph).await?),
        }
    }

    async fn load(&self, version: u32) -> anyhow::Result<Arc<SchemaSnapshot>> {
        let ontology = if version == self.embedded.schema_version() {
            self.embedded.load_ontology()?
        } else {
            self.catalog.load(version).await?.load_ontology()?
        };
        let ontology = Arc::new(ontology.with_schema_version_prefix(&table_prefix(version)));
        let expected_tables: Vec<String> = GraphSchema::from_ontology(&ontology)?
            .table_names()
            .into_iter()
            .map(String::from)
            .collect();
        if !version_tables_complete(&self.graph, version, &expected_tables).await? {
            return Err(anyhow!("v{version} tables are incomplete"));
        }
        let path_visibility_dict_available = self.probe_path_visibility_dict(version).await;
        SchemaSnapshot::new(version, ontology, path_visibility_dict_available).map(Arc::new)
    }

    async fn probe_path_visibility_dict(&self, version: u32) -> bool {
        probe_path_visibility_dict(&self.graph, version, self.deployment_kind).await
    }
}

pub async fn probe_path_visibility_dict(
    graph: &ArrowClickHouseClient,
    version: u32,
    deployment_kind: DeploymentKind,
) -> bool {
    if deployment_kind == DeploymentKind::Com {
        return false;
    }
    let dict_name = quote_sql_literal(&path_visibility_dict_name(version));
    let attr = quote_sql_literal(CAPABILITY_MASK_ATTR);
    let sql = format!("SELECT dictGetOrDefault({dict_name}, {attr}, '', toInt64(0))");
    match graph.query(&sql).fetch_arrow().await {
        Ok(_) => true,
        Err(error) => {
            warn!(
                safe(ERROR_TYPE) = "path_visibility_dict_probe",
                expanded(ERROR_MESSAGE) = %error,
                "path visibility dictionary unavailable; degrading to member-only"
            );
            false
        }
    }
}

fn fits_ontology(query: &NamedQuery, ontology: &Arc<Ontology>) -> Result<(), String> {
    let json = query
        .render_example_language(Language::Json)
        .map_err(|error| error.to_string())?;
    validate_normalize(&json, ontology).map_err(|error| error.to_string())?;
    let gql = query
        .render_example_language(Language::Gql)
        .map_err(|error| error.to_string())?;
    validate_normalize_gql(&gql, ontology).map_err(|error| error.to_string())?;
    Ok(())
}

fn register_state_gauge(active: &Arc<ActiveSchema>) {
    use orbit_observability::server::schema_watcher as spec;
    let active = Arc::downgrade(active);
    spec::STATE.build_observable_gauge_i64(&orbit_observability::meter(), move |observer| {
        let Some(active) = active.upgrade() else {
            return;
        };
        let ready = active.installed().is_some();
        for (state, holds) in [("ready", ready), ("pending", !ready)] {
            observer.observe(
                i64::from(holds),
                &[KeyValue::new(spec::labels::STATE, state)],
            );
        }
    });
}
