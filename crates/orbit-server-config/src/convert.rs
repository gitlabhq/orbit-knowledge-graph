//! Building the runtime configuration types from the generated schema types.

use std::collections::HashMap;
use std::net::{AddrParseError, SocketAddr};

use settings::{QueryConfig, QuerySettings};

use crate::analytics::{
    AnalyticsConfig, AnalyticsConsent, DeploymentConfig, DeploymentEnvironment, DeploymentKind,
};
use crate::app::AppConfig;
use crate::billing::{BillingAuthMode, BillingConfig, QuotaAuthMode, QuotaConfig};
use crate::clickhouse::{ClickHouseConfiguration, ProfilingConfig};
use crate::clickhouse_setup::ClickHouseSetupConfig;
use crate::engine::{
    CodeBackfillSweepConfig, CodeIndexingPipelineConfig, CodeIndexingTaskHandlerConfig,
    CronSchedule, DatalakeRetryConfig, EngineConfiguration, EntityHandlerConfig,
    GlobalDispatcherConfig, GraphStatsConfig, HandlersConfiguration, IndexerModule,
    MigrationCompletionConfig, NamespaceDeletionSchedulerConfig, NamespaceDispatcherConfig,
    NamespaceFreshnessConfig, ScheduleConfig, ScheduleConfiguration, ScheduledTasksConfiguration,
    SiphonRouterConfig, StaleEdgeReconciliationConfig, SubscriptionConfig, TableCleanupConfig,
};
use crate::engine_next::{
    EngineNextConfiguration, EngineNextLane, EngineNextNats, EngineNextTimer,
};
use crate::features::{Feature, FeatureScope, FeaturesConfig};
use crate::gitlab::{GitlabConfig, JwtConfig};
use crate::grpc::GrpcConfig;
use crate::health_check::{HealthCheckConfig, NamespaceTarget};
use crate::metrics::{ExpandedLogsConfig, MetricsConfig, OtelConfig, PrometheusConfig};
use crate::nats::NatsConfiguration;
use crate::object_storage::{ObjectStorageAuth, ObjectStorageConfig, ObjectStorageProvider};
use crate::observability::ObservabilityConfig;
use crate::probe_server::ProbeServerConfig;
use crate::proto;
use crate::schema::SchemaConfig;
use crate::tls::{ListenerTlsConfig, TlsConfig};

/// A value the schema cannot constrain but the runtime types require.
///
/// Protobuf has no socket address or cron expression, so those are still
/// parsed here and can still fail.
#[derive(Debug, thiserror::Error)]
pub enum ConvertError {
    #[error("{field} is not a socket address: {source}")]
    BindAddress {
        field: &'static str,
        #[source]
        source: AddrParseError,
    },
    #[error("schedule.tasks.{task}.cron is not a cron expression: {source}")]
    Cron {
        task: &'static str,
        #[source]
        source: croner::errors::CronError,
    },
    #[error("{field} is {value}, which is not one of its declared values")]
    UnknownEnum { field: &'static str, value: i32 },
    #[error("metrics.prometheus.port is {0}, which is not a port number")]
    PortRange(u32),
    #[error(
        "analytics.consent and the deprecated analytics.enabled are both set; set analytics.consent alone"
    )]
    AnalyticsConsentConflict,
    #[error(
        "require_root_namespace_allowlist is true, so root_namespace_allowlist must list at least one root namespace ID"
    )]
    EmptyRootNamespaceAllowlist,
}

type Result<T> = std::result::Result<T, ConvertError>;

/// The loader validates before conversion, so an unset field the schema marks
/// required means the schema and the Rust types have drifted apart.
fn present<T>(value: Option<T>) -> T {
    value.expect("a field the schema marks required is set")
}

fn address(value: &str, field: &'static str) -> Result<SocketAddr> {
    value
        .parse()
        .map_err(|source| ConvertError::BindAddress { field, source })
}

fn cron(
    expression: String,
    run_timeout_secs: u64,
    task: &'static str,
) -> Result<ScheduleConfiguration> {
    CronSchedule::try_from(expression)
        .map(|cron| ScheduleConfiguration {
            cron,
            run_timeout_secs,
        })
        .map_err(|source| ConvertError::Cron { task, source })
}

impl TryFrom<proto::Config> for AppConfig {
    type Error = ConvertError;

    fn try_from(config: proto::Config) -> Result<Self> {
        Ok(Self {
            grpc_bind_address: address(&present(config.grpc_bind_address), "grpc_bind_address")?,
            jwt_clock_skew_secs: present(config.jwt_clock_skew_secs),
            health_check_url: config.health_check_url,
            nats: nats(present(config.nats))?,
            datalake: clickhouse(present(config.datalake)),
            graph: clickhouse(present(config.graph)),
            clickhouse_setup: clickhouse_setup(present(config.clickhouse_setup)),
            engine: engine(present(config.engine))?,
            gitlab: gitlab(present(config.gitlab)),
            schedule: schedule_config(present(config.schedule))?,
            health_check: health_check(present(config.health_check))?,
            metrics: metrics(present(config.metrics))?,
            probe_server: probe_server(present(config.probe_server))?,
            tls: tls(present(config.tls)),
            query: query(present(config.query)),
            grpc: grpc(present(config.grpc))?,
            schema: schema(present(config.schema)),
            analytics: analytics(present(config.analytics))?,
            billing: billing(present(config.billing))?,
            features: features(config.features),
            object_storage: object_storage(present(config.object_storage))?,
            engine_next: config.engine_next.map(engine_next).transpose()?,
            observability: observability(present(config.gitlab_observability)),
            root_namespace_allowlist: root_namespace_allowlist(
                config.root_namespace_allowlist,
                present(config.require_root_namespace_allowlist),
            )?,
        })
    }
}

fn nats(value: proto::Nats) -> Result<NatsConfiguration> {
    Ok(NatsConfiguration {
        url: present(value.url),
        username: value.username,
        password: value.password,
        tls_ca_cert_path: value.tls_ca_cert_path,
        tls_cert_path: value.tls_cert_path,
        tls_key_path: value.tls_key_path,
        connection_timeout_secs: present(value.connection_timeout_secs),
        request_timeout_secs: present(value.request_timeout_secs),
        ack_wait_secs: present(value.ack_wait_secs),
        max_deliver: value.max_deliver,
        subscription_buffer_size: present(value.subscription_buffer_size) as usize,
        consumer_name: value.consumer_name,
        batch_size: present(value.batch_size) as usize,
        auto_create_streams: present(value.auto_create_streams),
        stream_replicas: present(value.stream_replicas) as usize,
        stream_max_age_secs: value.stream_max_age_secs,
        stream_max_bytes: value.stream_max_bytes,
        stream_max_messages: value.stream_max_messages,
        fetch_expires_secs: present(value.fetch_expires_secs),
        consumer_inactive_threshold_secs: present(value.consumer_inactive_threshold_secs),
        release_gc_idle_threshold_secs: present(value.release_gc_idle_threshold_secs),
    })
}

fn clickhouse(value: proto::ClickHouse) -> ClickHouseConfiguration {
    let profiling = present(value.profiling);
    ClickHouseConfiguration {
        database: present(value.database),
        url: present(value.url),
        username: present(value.username),
        password: value.password,
        compatibility: present(value.compatibility),
        session_settings: value.session_settings,
        replicated: present(value.replicated),
        insert_settings: value.insert_settings,
        profiling: ProfilingConfig {
            enabled: present(profiling.enabled),
            explain: present(profiling.explain),
            query_log: present(profiling.query_log),
            processors: present(profiling.processors),
            instance_health: present(profiling.instance_health),
        },
    }
}

fn clickhouse_setup(value: proto::ClickHouseSetup) -> ClickHouseSetupConfig {
    ClickHouseSetupConfig {
        admin_username: present(value.admin_username),
        admin_password: value.admin_password,
        writer_password: value.writer_password,
        reader_password: value.reader_password,
        siphon_reader_password: value.siphon_reader_password,
    }
}

fn gitlab(value: proto::Gitlab) -> GitlabConfig {
    let jwt = present(value.jwt);
    GitlabConfig {
        base_url: value.base_url,
        jwt: JwtConfig {
            signing_key: jwt.signing_key,
            verifying_key: jwt.verifying_key,
        },
        resolve_host: value.resolve_host,
    }
}

fn tls(value: proto::Tls) -> TlsConfig {
    let internal = present(value.internal);
    TlsConfig {
        cert_path: value.cert_path,
        key_path: value.key_path,
        internal: ListenerTlsConfig {
            enabled: present(internal.enabled),
            cert_path: internal.cert_path,
            key_path: internal.key_path,
        },
    }
}

fn engine(value: proto::Engine) -> Result<EngineConfiguration> {
    let handlers = present(value.handlers);
    let entity = present(handlers.entity_handler);
    let code = present(handlers.code_indexing_task);
    let pipeline = present(code.pipeline);
    let retry = present(value.datalake_retry);

    Ok(EngineConfiguration {
        max_concurrent_workers: value.max_concurrent_workers.map(|workers| workers as usize),
        concurrency_groups: value
            .concurrency_groups
            .into_iter()
            .map(|(group, limit)| (group, limit as usize))
            .collect(),
        topics: value
            .topics
            .into_iter()
            .map(|(topic, config)| {
                (
                    topic,
                    SubscriptionConfig {
                        concurrency_group: config.concurrency_group,
                        max_attempts: config.max_attempts,
                        retry_interval_secs: config.retry_interval_secs,
                        dead_letter_on_exhaustion: config.dead_letter_on_exhaustion,
                        max_ack_pending: config.max_ack_pending,
                    },
                )
            })
            .collect(),
        handlers: HandlersConfiguration {
            entity_handler: EntityHandlerConfig {
                datalake_batch_size: entity.datalake_batch_size,
                batch_size_overrides: entity.batch_size_overrides,
                system_notes_resolve_lookup_batch_size: present(
                    entity.system_notes_resolve_lookup_batch_size,
                ) as usize,
                datalake_max_threads: present(entity.datalake_max_threads),
            },
            code_indexing_task: CodeIndexingTaskHandlerConfig {
                pipeline: code_indexing_pipeline(pipeline),
            },
        },
        datalake_retry: DatalakeRetryConfig {
            halving_initial_block_size: present(retry.halving_initial_block_size),
            halving_min_block_size: present(retry.halving_min_block_size),
        },
        modules: value
            .modules
            .into_iter()
            .map(|module| indexer_module(module, "engine.modules"))
            .collect::<Result<_>>()?,
    })
}

fn indexer_module(value: i32, field: &'static str) -> Result<IndexerModule> {
    match proto::IndexerModule::try_from(value) {
        Ok(proto::IndexerModule::Sdlc) => Ok(IndexerModule::Sdlc),
        Ok(proto::IndexerModule::Code) => Ok(IndexerModule::Code),
        Ok(proto::IndexerModule::NamespaceDeletion) => Ok(IndexerModule::NamespaceDeletion),
        Err(_) => Err(ConvertError::UnknownEnum { field, value }),
    }
}

fn engine_next(value: proto::EngineNext) -> Result<EngineNextConfiguration> {
    let modules = value
        .modules
        .into_iter()
        .map(|module| indexer_module(module, "engine_next.modules"))
        .collect::<Result<_>>()?;
    let timers = value
        .timers
        .into_iter()
        .map(|(name, timer)| {
            (
                name,
                EngineNextTimer {
                    every: present(timer.every),
                },
            )
        })
        .collect();
    let lanes = value
        .lanes
        .into_iter()
        .map(|(lane, config)| {
            let config = EngineNextLane {
                slots: present(config.slots),
                timeout: present(config.timeout),
                max_age: config.max_age,
                on_timeout: config.on_timeout,
            };
            (lane, config)
        })
        .collect();
    let nats = value.nats.unwrap_or_default();
    Ok(EngineNextConfiguration {
        modules,
        planner: value.planner.unwrap_or(false),
        timers,
        lanes,
        nats: EngineNextNats {
            replicas: nats.replicas,
            ack_wait: nats.ack_wait,
            idle_poll: nats.idle_poll,
            fetch_expires: nats.fetch_expires,
            stream_check: nats.stream_check,
        },
    })
}

fn code_indexing_pipeline(value: proto::CodeIndexingPipeline) -> CodeIndexingPipelineConfig {
    CodeIndexingPipelineConfig {
        max_file_size_bytes: present(value.max_file_size_bytes),
        max_files: present(value.max_files) as usize,
        max_total_bytes: present(value.max_total_bytes),
        max_repository_files: present(value.max_repository_files) as usize,
        source_memory_budget_bytes: present(value.source_memory_budget_bytes),
        source_compress_spill: present(value.source_compress_spill),
        worker_threads: present(value.worker_threads) as usize,
        max_concurrent_languages: present(value.max_concurrent_languages) as usize,
        per_file_timeout_ms: present(value.per_file_timeout_ms),
        per_file_parse_timeout_ms: present(value.per_file_parse_timeout_ms),
        per_file_walk_timeout_ms: present(value.per_file_walk_timeout_ms),
        per_file_ssa_timeout_ms: present(value.per_file_ssa_timeout_ms),
        cross_file_resolve_timeout_ms: present(value.cross_file_resolve_timeout_ms),
        max_tree_depth: present(value.max_tree_depth) as usize,
        max_cross_file_names: present(value.max_cross_file_names) as usize,
        max_manifest_bytes: present(value.max_manifest_bytes),
        max_file_edges: present(value.max_file_edges) as usize,
        job_timeout_secs: present(value.job_timeout_secs),
        fetch_concurrency: present(value.fetch_concurrency) as usize,
        archive_storage_budget: present(value.archive_storage_budget) as usize,
        archive_tenant_budget: present(value.archive_tenant_budget) as usize,
        archive_lease_ttl_secs: present(value.archive_lease_ttl_secs),
        archive_lease_max_wait_secs: present(value.archive_lease_max_wait_secs),
        write_slice_rows: present(value.write_slice_rows) as usize,
        write_max_concurrent: present(value.write_max_concurrent) as usize,
        small_repo_max_files: present(value.small_repo_max_files) as usize,
        small_indexing_slots: value.small_indexing_slots.map(|slots| slots as usize),
        big_indexing_slots: value.big_indexing_slots.map(|slots| slots as usize),
    }
}

fn root_namespace_allowlist(allowlist: Vec<i64>, required: bool) -> Result<Vec<i64>> {
    if required && allowlist.is_empty() {
        return Err(ConvertError::EmptyRootNamespaceAllowlist);
    }
    Ok(allowlist)
}

fn schedule_config(value: proto::Schedule) -> Result<ScheduleConfig> {
    let tasks = present(value.tasks);
    let global = present(tasks.global);
    let namespace = present(tasks.namespace);
    let siphon = present(tasks.siphon);
    let code_backfill = present(tasks.code_backfill);
    let table_cleanup = present(tasks.table_cleanup);
    let namespace_deletion = present(tasks.namespace_deletion);
    let migration_completion = present(tasks.migration_completion);
    let stale_edge = present(tasks.stale_edge_reconciliation);
    let namespace_freshness = present(tasks.namespace_freshness);
    let graph_stats = present(tasks.graph_stats);

    Ok(ScheduleConfig {
        tasks: ScheduledTasksConfiguration {
            global: GlobalDispatcherConfig {
                schedule: cron(
                    present(global.cron),
                    present(global.run_timeout_secs),
                    "global",
                )?,
            },
            namespace: NamespaceDispatcherConfig {
                schedule: cron(
                    present(namespace.cron),
                    present(namespace.run_timeout_secs),
                    "namespace",
                )?,
                sweep_interval_secs: present(namespace.sweep_interval_secs),
            },
            siphon: SiphonRouterConfig {
                events_stream_name: present(siphon.events_stream_name),
                batch_size: present(siphon.batch_size) as usize,
            },
            code_backfill: CodeBackfillSweepConfig {
                schedule: cron(
                    present(code_backfill.cron),
                    present(code_backfill.run_timeout_secs),
                    "code-backfill",
                )?,
                publish_window: present(code_backfill.publish_window) as usize,
                stale_sweeps_per_tick: present(code_backfill.stale_sweeps_per_tick) as usize,
            },
            table_cleanup: TableCleanupConfig {
                schedule: cron(
                    present(table_cleanup.cron),
                    present(table_cleanup.run_timeout_secs),
                    "table-cleanup",
                )?,
            },
            namespace_deletion: NamespaceDeletionSchedulerConfig {
                schedule: cron(
                    present(namespace_deletion.cron),
                    present(namespace_deletion.run_timeout_secs),
                    "namespace-deletion",
                )?,
            },
            migration_completion: MigrationCompletionConfig {
                schedule: cron(
                    present(migration_completion.cron),
                    present(migration_completion.run_timeout_secs),
                    "migration-completion",
                )?,
            },
            stale_edge_reconciliation: StaleEdgeReconciliationConfig {
                schedule: cron(
                    present(stale_edge.cron),
                    present(stale_edge.run_timeout_secs),
                    "stale-edge-reconciliation",
                )?,
                lookback_secs: present(stale_edge.lookback_secs),
            },
            namespace_freshness: NamespaceFreshnessConfig {
                schedule: cron(
                    present(namespace_freshness.cron),
                    present(namespace_freshness.run_timeout_secs),
                    "namespace-freshness",
                )?,
            },
            graph_stats: GraphStatsConfig {
                schedule: cron(
                    present(graph_stats.cron),
                    present(graph_stats.run_timeout_secs),
                    "graph-stats",
                )?,
            },
        },
    })
}

fn health_check(value: proto::HealthCheck) -> Result<HealthCheckConfig> {
    Ok(HealthCheckConfig {
        bind_address: address(&present(value.bind_address), "health_check.bind_address")?,
        targets: value
            .targets
            .into_iter()
            .map(|target| NamespaceTarget {
                namespace: present(target.namespace),
                deployments: target.deployments,
                stateful_sets: target.stateful_sets,
            })
            .collect(),
    })
}

fn metrics(value: proto::Metrics) -> Result<MetricsConfig> {
    let expanded = present(value.expanded_logs);
    let otel = present(value.otel);
    let prometheus = present(value.prometheus);

    Ok(MetricsConfig {
        log_level: value.log_level,
        expanded_logs: ExpandedLogsConfig {
            global_override: present(expanded.global_override),
            root_namespace_ids: expanded.root_namespace_ids,
        },
        otel: OtelConfig {
            enabled: present(otel.enabled),
            endpoint: present(otel.endpoint),
        },
        prometheus: PrometheusConfig {
            enabled: present(prometheus.enabled),
            port: prometheus
                .port
                .map(|port| u16::try_from(port).map_err(|_| ConvertError::PortRange(port)))
                .transpose()?,
        },
    })
}

fn probe_server(value: proto::ProbeServer) -> Result<ProbeServerConfig> {
    Ok(ProbeServerConfig {
        bind_address: value
            .bind_address
            .map(|bind| address(&bind, "probe_server.bind_address"))
            .transpose()?,
    })
}

fn query(value: proto::QuerySettings) -> QuerySettings {
    QuerySettings {
        default: query_config(present(value.default)),
        overrides: value
            .overrides
            .into_iter()
            .map(|(name, config)| (name, query_config(config)))
            .collect(),
    }
}

fn query_config(value: proto::QueryConfig) -> QueryConfig {
    QueryConfig {
        max_execution_time: value.max_execution_time,
        max_memory_usage: value.max_memory_usage,
        max_bytes_to_read: value.max_bytes_to_read,
        max_rows_to_read: value.max_rows_to_read,
        max_rows_in_set: value.max_rows_in_set,
        max_ast_elements: value.max_ast_elements,
        max_expanded_ast_elements: value.max_expanded_ast_elements,
        max_ast_depth: value.max_ast_depth,
        use_query_cache: value.use_query_cache,
        query_cache_ttl: value.query_cache_ttl,
        compiler_derived: Default::default(),
    }
}

fn grpc(value: proto::Grpc) -> Result<GrpcConfig> {
    Ok(GrpcConfig {
        keepalive_interval_secs: present(value.keepalive_interval_secs),
        keepalive_timeout_secs: present(value.keepalive_timeout_secs),
        tcp_keepalive_secs: present(value.tcp_keepalive_secs),
        connection_window_size: present(value.connection_window_size),
        stream_window_size: present(value.stream_window_size),
        concurrency_limit: present(value.concurrency_limit) as usize,
        max_connection_age_secs: value.max_connection_age_secs,
        max_connection_age_grace_secs: present(value.max_connection_age_grace_secs),
        stream_timeout_secs: present(value.stream_timeout_secs),
        max_header_list_size_bytes: present(value.max_header_list_size_bytes),
        result_chunk_bytes: present(value.result_chunk_bytes) as usize,
        max_result_bytes: present(value.max_result_bytes) as usize,
        shutdown_drain_timeout_secs: present(value.shutdown_drain_timeout_secs),
    })
}

fn schema(value: proto::Schema) -> SchemaConfig {
    SchemaConfig {
        max_retained_versions: present(value.max_retained_versions),
        version_poll_interval_secs: present(value.version_poll_interval_secs),
        indexer_schema_wait_timeout_secs: present(value.indexer_schema_wait_timeout_secs),
    }
}

#[allow(deprecated)]
fn analytics_consent(value: &proto::Analytics) -> Result<AnalyticsConsent> {
    match (value.enabled, value.consent) {
        (Some(_), Some(_)) => Err(ConvertError::AnalyticsConsentConflict),
        (Some(true), None) => Ok(AnalyticsConsent::Always),
        (Some(false), None) => Ok(AnalyticsConsent::Never),
        (None, None) => Ok(AnalyticsConsent::FollowGitlab),
        (None, Some(consent)) => match proto::AnalyticsConsent::try_from(consent) {
            Ok(proto::AnalyticsConsent::FollowGitlab) => Ok(AnalyticsConsent::FollowGitlab),
            Ok(proto::AnalyticsConsent::Always) => Ok(AnalyticsConsent::Always),
            Ok(proto::AnalyticsConsent::Never) => Ok(AnalyticsConsent::Never),
            Err(_) => Err(ConvertError::UnknownEnum {
                field: "analytics.consent",
                value: consent,
            }),
        },
    }
}

fn analytics(value: proto::Analytics) -> Result<AnalyticsConfig> {
    let consent = analytics_consent(&value)?;
    let deployment = present(value.deployment);
    Ok(AnalyticsConfig {
        consent,
        collector_url: present(value.collector_url),
        local_collector_url: present(value.local_collector_url),
        deployment: DeploymentConfig {
            kind: match proto::DeploymentKind::try_from(present(deployment.r#type)) {
                Ok(proto::DeploymentKind::SelfManaged) => DeploymentKind::SelfManaged,
                Ok(proto::DeploymentKind::Com) => DeploymentKind::Com,
                Ok(proto::DeploymentKind::Dedicated) => DeploymentKind::Dedicated,
                Err(_) => {
                    return Err(ConvertError::UnknownEnum {
                        field: "analytics.deployment.type",
                        value: present(deployment.r#type),
                    });
                }
            },
            environment: match proto::DeploymentEnvironment::try_from(present(
                deployment.environment,
            )) {
                Ok(proto::DeploymentEnvironment::Development) => DeploymentEnvironment::Development,
                Ok(proto::DeploymentEnvironment::Staging) => DeploymentEnvironment::Staging,
                Ok(proto::DeploymentEnvironment::Production) => DeploymentEnvironment::Production,
                Err(_) => {
                    return Err(ConvertError::UnknownEnum {
                        field: "analytics.deployment.environment",
                        value: present(deployment.environment),
                    });
                }
            },
        },
    })
}

fn billing(value: proto::Billing) -> Result<BillingConfig> {
    let quota = present(value.quota);
    Ok(BillingConfig {
        enabled: present(value.enabled),
        collector_url: present(value.collector_url),
        auth_mode: match proto::BillingAuthMode::try_from(present(value.auth_mode)) {
            Ok(proto::BillingAuthMode::Oidc) => BillingAuthMode::Oidc,
            Ok(proto::BillingAuthMode::CloudConnector) => BillingAuthMode::CloudConnector,
            Err(_) => {
                return Err(ConvertError::UnknownEnum {
                    field: "billing.auth_mode",
                    value: present(value.auth_mode),
                });
            }
        },
        quota: QuotaConfig {
            enabled: present(quota.enabled),
            customers_dot_url: present(quota.customers_dot_url),
            auth_mode: match proto::QuotaAuthMode::try_from(present(quota.auth_mode)) {
                Ok(proto::QuotaAuthMode::AdminToken) => QuotaAuthMode::AdminToken,
                Ok(proto::QuotaAuthMode::LicenseChecksum) => QuotaAuthMode::LicenseChecksum,
                Err(_) => {
                    return Err(ConvertError::UnknownEnum {
                        field: "billing.quota.auth_mode",
                        value: present(quota.auth_mode),
                    });
                }
            },
            api_user: quota.api_user,
            api_token: quota.api_token,
            request_timeout_ms: present(quota.request_timeout_ms),
            fallback_cache_ttl_secs: present(quota.fallback_cache_ttl_secs),
        },
    })
}

fn features(value: HashMap<String, proto::FeatureScope>) -> FeaturesConfig {
    value
        .into_iter()
        .map(|(name, scope)| {
            let feature: Feature = serde_json::from_value(serde_json::Value::String(name))
                .expect("the schema lists only features this release knows");
            (
                feature,
                FeatureScope {
                    enabled: present(scope.enabled),
                    namespaces: scope.namespaces,
                },
            )
        })
        .collect()
}

fn observability(value: proto::GitlabObservability) -> ObservabilityConfig {
    ObservabilityConfig {
        provisioner_url: value.provisioner_url,
        provisioner_api_key: value.provisioner_api_key,
        host_map_refresh_seconds: present(value.host_map_refresh_seconds),
        host_map_retry_after_seconds: present(value.host_map_retry_after_seconds),
        request_timeout_seconds: present(value.request_timeout_seconds),
        query_timeout_seconds: present(value.query_timeout_seconds),
        allow_plain_http_tenant_routes: value.allow_plain_http_tenant_routes.unwrap_or(false),
    }
}

fn object_storage(value: proto::ObjectStorage) -> Result<ObjectStorageConfig> {
    Ok(ObjectStorageConfig {
        enabled: present(value.enabled),
        provider: match proto::ObjectStorageProvider::try_from(present(value.provider)) {
            Ok(proto::ObjectStorageProvider::S3) => ObjectStorageProvider::S3,
            Ok(proto::ObjectStorageProvider::Gcs) => ObjectStorageProvider::Gcs,
            Ok(proto::ObjectStorageProvider::Local) => ObjectStorageProvider::Local,
            Err(_) => {
                return Err(ConvertError::UnknownEnum {
                    field: "object_storage.provider",
                    value: present(value.provider),
                });
            }
        },
        bucket: present(value.bucket),
        prefix: present(value.prefix),
        auth: match proto::ObjectStorageAuth::try_from(present(value.auth)) {
            Ok(proto::ObjectStorageAuth::Identity) => ObjectStorageAuth::Identity,
            Ok(proto::ObjectStorageAuth::Static) => ObjectStorageAuth::Static,
            Err(_) => {
                return Err(ConvertError::UnknownEnum {
                    field: "object_storage.auth",
                    value: present(value.auth),
                });
            }
        },
        region: value.region,
        endpoint: value.endpoint,
        path_style: present(value.path_style),
        allow_http: present(value.allow_http),
        ca_cert_path: value.ca_cert_path,
        access_key_id: value.access_key_id,
        secret_access_key: value.secret_access_key,
        session_token: value.session_token,
        service_account_key: value.service_account_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use labkit_config::{Format, Loader};

    fn loader() -> Loader {
        Loader::new()
            .with_descriptors(proto::FILE_DESCRIPTOR_SET)
            .expect("the generated descriptor set registers")
    }

    fn defaults_as_json() -> Vec<u8> {
        let document: serde_json::Value = orbit_utils::yaml::from_str(crate::EMBEDDED_DEFAULTS)
            .expect("config/default.yaml parses");
        serde_json::to_vec(&document).expect("a parsed document re-serialises")
    }

    /// The schema covers `config/default.yaml` exactly: strict mode rejects any
    /// key the schema does not declare, so a field missing from the proto fails
    /// here rather than being dropped at startup.
    #[test]
    fn the_schema_declares_every_key_in_the_embedded_defaults() {
        loader()
            .with_strict_mode()
            .load_bytes::<proto::Config>(&defaults_as_json(), Format::Json)
            .expect("the embedded defaults load under strict mode");
    }

    /// Conversion expects every field the schema requires, so a field it reads
    /// with `present` but the schema leaves optional would panic at startup.
    /// Unsetting each key the defaults set must fail validation or convert.
    #[test]
    fn a_field_the_schema_leaves_optional_converts_when_unset() {
        fn pointers(value: &serde_json::Value, at: &str, out: &mut Vec<String>) {
            if let serde_json::Value::Object(object) = value {
                for (key, value) in object {
                    let path = format!("{at}/{}", key.replace('~', "~0").replace('/', "~1"));
                    pointers(value, &path, out);
                    out.push(path);
                }
            }
        }

        let defaults: serde_json::Value = orbit_utils::yaml::from_str(crate::EMBEDDED_DEFAULTS)
            .expect("config/default.yaml parses");
        let mut paths = Vec::new();
        pointers(&defaults, "", &mut paths);

        let loader = loader();
        let panicked: Vec<_> = paths
            .into_iter()
            .filter(|path| {
                let mut document = defaults.clone();
                *document
                    .pointer_mut(path)
                    .expect("the path came from this document") = serde_json::Value::Null;
                let json = serde_json::to_vec(&document).expect("a document re-serialises");
                let Ok(loaded) = loader.load_bytes::<proto::Config>(&json, Format::Json) else {
                    return false;
                };
                std::panic::catch_unwind(|| AppConfig::try_from(loaded)).is_err()
            })
            .collect();

        assert!(
            panicked.is_empty(),
            "conversion panics on these fields when unset; mark them required in config.proto: {panicked:?}"
        );
    }

    #[test]
    fn an_unparseable_bind_address_is_reported_with_its_field() {
        let error = address("not-an-address", "grpc_bind_address").unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("grpc_bind_address is not a socket address"),
            "{error}"
        );
    }

    #[test]
    fn the_schema_lists_every_feature_this_release_knows() {
        let pool = prost_reflect::DescriptorPool::decode(proto::FILE_DESCRIPTOR_SET).unwrap();
        let rules = pool.get_extension_by_name("buf.validate.field").unwrap();
        let field = pool
            .get_message_by_name("orbit.config.v1.Config")
            .unwrap()
            .get_field_by_name("features")
            .unwrap();
        let message = |parent: &prost_reflect::DynamicMessage, name| {
            parent
                .get_field_by_name(name)
                .unwrap()
                .as_message()
                .unwrap()
                .clone()
        };
        let rules = field
            .options()
            .get_extension(&rules)
            .as_message()
            .unwrap()
            .clone();
        let keys = message(&message(&message(&rules, "map"), "keys"), "string");
        let listed: Vec<String> = keys
            .get_field_by_name("in")
            .unwrap()
            .as_list()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect();

        assert_eq!(listed, <Feature as strum::VariantNames>::VARIANTS);
    }
}
