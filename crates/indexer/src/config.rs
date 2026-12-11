use orbit_server_config::{
    AnalyticsConfig, AppConfig, ClickHouseConfiguration, EngineConfiguration,
    EngineNextConfiguration, GitlabClientConfiguration, NatsConfiguration, ScheduleConfig,
    SchemaConfig,
};
use thiserror::Error;

use crate::engine::handler::HandlerInitError;

#[derive(Clone, Debug)]
pub struct IndexerConfig {
    pub nats: NatsConfiguration,
    pub graph: ClickHouseConfiguration,
    pub datalake: ClickHouseConfiguration,
    pub engine: EngineConfiguration,
    pub gitlab: Option<GitlabClientConfiguration>,
    pub schedule: ScheduleConfig,
    pub schema: SchemaConfig,
    pub analytics: AnalyticsConfig,
    pub engine_next: Option<EngineNextConfiguration>,
    pub root_namespace_allowlist: Vec<i64>,
}

impl From<&AppConfig> for IndexerConfig {
    fn from(config: &AppConfig) -> Self {
        Self {
            nats: config.nats.clone(),
            graph: config.graph.clone(),
            datalake: config.datalake.clone(),
            engine: config.engine.clone(),
            gitlab: config.gitlab_client_config(),
            schedule: config.schedule.clone(),
            root_namespace_allowlist: config.root_namespace_allowlist.clone(),
            schema: config.schema.clone(),
            analytics: config.analytics.clone(),
            engine_next: config.engine_next.clone(),
        }
    }
}

#[derive(Debug, Error, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum IndexerError {
    #[error("NATS connection failed: {0}")]
    NatsConnection(#[from] crate::nats::NatsError),

    #[strum(serialize = "clickhouse_connection")]
    #[error("ClickHouse connection failed: {0}")]
    ClickHouseConnection(#[from] crate::clickhouse::WriteError),

    #[error("Engine error: {0}")]
    Engine(#[from] crate::engine::EngineError),

    #[error("Handler initialization failed: {0}")]
    HandlerInit(#[from] HandlerInitError),

    #[error("Schema version error: {0}")]
    SchemaVersion(#[from] orbit_migrations::version::SchemaVersionError),

    #[error("Schema readiness wait failed: {0}")]
    SchemaWait(#[from] crate::schema::version::SchemaWaitError),

    #[error("Invalid graph ClickHouse configuration: {0}")]
    InvalidGraphConfig(#[from] orbit_server_config::ConfigurationError),

    #[error("Analytics tracker initialization failed: {0}")]
    Analytics(#[from] labkit_events::Error),
}

#[derive(Clone, Debug)]
pub struct DispatcherConfig {
    pub nats: NatsConfiguration,
    pub graph: ClickHouseConfiguration,
    pub datalake: ClickHouseConfiguration,
    pub schedule: ScheduleConfig,
    pub schema: SchemaConfig,
    pub gitlab: Option<GitlabClientConfiguration>,
    pub analytics: AnalyticsConfig,
    pub engine_next: Option<EngineNextConfiguration>,
    pub root_namespace_allowlist: Vec<i64>,
}

impl From<&AppConfig> for DispatcherConfig {
    fn from(config: &AppConfig) -> Self {
        Self {
            nats: config.nats.clone(),
            graph: config.graph.clone(),
            datalake: config.datalake.clone(),
            schedule: config.schedule.clone(),
            root_namespace_allowlist: config.root_namespace_allowlist.clone(),
            schema: config.schema.clone(),
            gitlab: config.gitlab_client_config(),
            analytics: config.analytics.clone(),
            engine_next: config.engine_next.clone(),
        }
    }
}

#[derive(Debug, Error, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum DispatcherError {
    #[error("invalid ontology: {0}")]
    Ontology(#[from] ontology::OntologyError),
    #[error("invalid layout: {0}")]
    Layout(#[from] query_data_model::DataModelError),
    #[error("ontology archive error: {0}")]
    Archive(#[from] orbit_migrations::catalog::CatalogError),

    #[error("schema version error: {0}")]
    SchemaVersion(#[from] orbit_migrations::version::SchemaVersionError),

    #[error("scheduler error: {0}")]
    Scheduler(#[from] crate::orchestrator::scheduled::SchedulerError),

    #[error("trigger error: {0}")]
    Trigger(#[from] crate::orchestrator::TriggerError),

    #[error("schema migration error: {0}")]
    Migration(#[from] crate::schema::migration::DispatcherMigrationError),

    #[error("analytics tracker initialization failed: {0}")]
    Analytics(#[from] labkit_events::Error),

    #[error("GitLab client initialization failed: {0}")]
    GitlabClient(#[from] HandlerInitError),
}
