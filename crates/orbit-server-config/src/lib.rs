//! Shared configuration types for the GKG service.
//!
//! All config struct definitions live here so that any crate in the workspace
//! can depend on this lightweight crate without pulling in heavy runtime
//! dependencies. Runtime methods that need external crates (e.g.
//! `ClickHouseConfiguration::build_client()` or `TlsConfig::load_tls_config()`)
//! stay in the crates that own the runtime logic.

pub mod analytics;
pub mod app;
pub mod billing;
pub mod clickhouse;
pub mod clickhouse_setup;
pub mod convert;
pub mod engine;
pub mod engine_next;
pub mod features;
pub mod gitlab;
pub mod grpc;
pub mod health_check;
pub mod merge;
pub mod metrics;
pub mod nats;
pub mod object_storage;
pub mod observability;
pub mod probe_server;
pub mod proto;
pub mod query;
pub mod resources;
pub mod schema;
pub mod secrets;
pub mod tls;
pub mod undeclared;

pub use analytics::{
    AnalyticsConfig, AnalyticsConsent, DeploymentConfig, DeploymentEnvironment, DeploymentKind,
};
pub use app::{AppConfig, ConfigError, EMBEDDED_DEFAULTS, SECRET_FILE_DIR, SharedAppConfig};
pub use billing::{BillingAuthMode, BillingConfig, QuotaAuthMode, QuotaConfig, QuotaConfigError};
pub use clickhouse::{ClickHouseConfiguration, ConfigurationError, ProfilingConfig};
pub use clickhouse_setup::ClickHouseSetupConfig;
pub use engine::{
    CodeBackfillSweepConfig, CodeIndexingPipelineConfig, CodeIndexingTaskHandlerConfig,
    CronSchedule, DatalakeRetryConfig, EngineConfiguration, EntityHandlerConfig,
    GlobalDispatcherConfig, GraphStatsConfig, HandlersConfiguration, IndexerModule,
    MigrationCompletionConfig, NamespaceDeletionSchedulerConfig, NamespaceDispatcherConfig,
    NamespaceFreshnessConfig, ScheduleConfig, ScheduleConfiguration, ScheduledTasksConfiguration,
    SiphonRouterConfig, StaleEdgeReconciliationConfig, SubscriptionConfig, TableCleanupConfig,
};
pub use engine_next::{EngineNextConfiguration, EngineNextLane, EngineNextNats, EngineNextTimer};
pub use features::{Feature, FeatureScope, FeaturesConfig};
pub use gitlab::{GitlabClientConfiguration, GitlabConfig, JwtConfig};
pub use grpc::{GrpcConfig, MaxConnectionAge};
pub use health_check::{HealthCheckConfig, NamespaceTarget};
pub use metrics::{ExpandedLogsConfig, MetricsConfig, OtelConfig, PrometheusConfig};
pub use nats::NatsConfiguration;
pub use object_storage::{ObjectStorageAuth, ObjectStorageConfig, ObjectStorageProvider};
pub use observability::{
    ObservabilityConfig, ObservabilityConfigError, ObservabilityResolverSettings,
};
pub use probe_server::{DEFAULT_PROBE_SERVER_PORT, ProbeServerConfig};
pub use query::{CompilerDerivedSettings, QueryConfig, QuerySettings};
pub use resources::{ContainerResources, MIN_DATALAKE_BATCH_SIZE, derive_concurrency_groups};
pub use schema::SchemaConfig;
pub use tls::TlsConfig;
