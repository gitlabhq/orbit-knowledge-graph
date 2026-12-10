use std::collections::HashMap;
use std::time::Duration;

use clickhouse_client::ArrowClickHouseClient;
use orbit_arrow::ColumnValue;
use orbit_server::content::observability::ObservabilityService;
use orbit_server::content::observability::host_map::TenantRoute;
use orbit_server::content::observability::traces::{self, TenantTraces, TraceLookup};
use orbit_server_config::ObservabilityResolverSettings;
use query_engine::shared::content::{ColumnResolver, PropertyRow, ResolverContext};

const QUERY_TIMEOUT: Duration = Duration::from_secs(15);

const SIGNOZ_INDEX_DDL: &str = "
CREATE TABLE IF NOT EXISTS signoz_index_v3 (
    ts_bucket_start UInt64,
    timestamp DateTime64(9),
    trace_id FixedString(32),
    span_id String,
    name LowCardinality(String),
    duration_nano UInt64,
    has_error Bool,
    attributes_string Map(LowCardinality(String), String)
) ENGINE = MergeTree()
ORDER BY (ts_bucket_start, timestamp)
";

const SIGNOZ_INDEX_WITH_PROMOTED_CI_IDS_DDL: &str = "
CREATE TABLE IF NOT EXISTS signoz_index_v3 (
    ts_bucket_start UInt64,
    timestamp DateTime64(9),
    trace_id FixedString(32),
    span_id String,
    name LowCardinality(String),
    duration_nano UInt64,
    has_error Bool,
    attributes_string Map(LowCardinality(String), String),
    `attribute_string_cicd$$pipeline$$run$$id` String DEFAULT attributes_string['cicd.pipeline.run.id'],
    `attribute_string_cicd$$pipeline$$task$$run$$id` String DEFAULT attributes_string['cicd.pipeline.task.run.id'],
    INDEX idx_cicd_pipeline_run_id `attribute_string_cicd$$pipeline$$run$$id` TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_cicd_task_run_id `attribute_string_cicd$$pipeline$$task$$run$$id` TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE = MergeTree()
ORDER BY (ts_bucket_start, timestamp)
";

const ADMIN_USER: &str = "default";
const ADMIN_PASSWORD: &str = "testpass";

struct TenantDatabase {
    url: String,
    database: String,
}

impl TenantDatabase {
    async fn new(ddl: &str) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let url = std::env::var("GKG_TEST_CLICKHOUSE_URL")
            .unwrap_or_else(|_| panic!("run integration tests through mise"));
        let database = format!(
            "{}gkg_observability_{}",
            std::env::var("GKG_TEST_DATABASE_PREFIX").unwrap_or_default(),
            uuid::Uuid::new_v4().simple()
        );
        admin(&url, "default")
            .execute(&format!("CREATE DATABASE `{database}`"))
            .await
            .expect("create tenant database");

        let tenant = Self { url, database };
        tenant.execute(ddl).await;
        tenant
    }

    async fn execute(&self, sql: &str) {
        admin(&self.url, &self.database)
            .execute(sql)
            .await
            .unwrap_or_else(|e| panic!("tenant statement failed: {e}\n{sql}"));
    }
}

fn admin(url: &str, database: &str) -> ArrowClickHouseClient {
    ArrowClickHouseClient::new_external_reader(
        url,
        database,
        ADMIN_USER,
        Some(ADMIN_PASSWORD),
        "observability-test",
    )
}

fn pipeline_started() -> i64 {
    now_unix() - 3_600
}

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64
}

fn bucket(unix: i64) -> u64 {
    (unix / 1_800 * 1_800) as u64
}

const ORBIT_READER_PASSWORD: &str = "orbit-test-secret";

fn reader_user(ctx: &TenantDatabase) -> String {
    format!("orbit_reader_{}", ctx.database)
}

fn reader_profile(ctx: &TenantDatabase) -> String {
    format!("orbit_reader_profile_{}", ctx.database)
}

async fn create_orbit_reader(ctx: &TenantDatabase) {
    let user = reader_user(ctx);
    let profile = reader_profile(ctx);
    ctx.execute(&format!(
        "CREATE SETTINGS PROFILE {profile} SETTINGS \
         readonly = 2 READONLY, \
         max_execution_time = 30 READONLY, \
         max_result_rows = 10000 READONLY, \
         max_bytes_to_read = 5000000000 READONLY, \
         max_memory_usage = 2000000000 READONLY"
    ))
    .await;
    ctx.execute(&format!(
        "CREATE USER {user} IDENTIFIED BY '{ORBIT_READER_PASSWORD}' \
         SETTINGS PROFILE {profile}"
    ))
    .await;
    ctx.execute(&format!("GRANT SELECT ON {}.* TO {user}", ctx.database))
        .await;
}

fn route(ctx: &TenantDatabase) -> TenantRoute {
    route_for_group(ctx, "12345")
}

fn route_for_group(ctx: &TenantDatabase, group_id: &str) -> TenantRoute {
    let (scheme, authority) = ctx
        .url
        .split_once("://")
        .expect("clickhouse url carries a scheme");
    let (host, port) = authority
        .trim_end_matches('/')
        .split_once(':')
        .expect("clickhouse url carries a port");

    TenantRoute {
        group_id: group_id.to_string(),
        scheme: scheme.to_string(),
        host: host.to_string(),
        port: port.to_string(),
        username: reader_user(ctx),
        password: ORBIT_READER_PASSWORD.to_string(),
        traces_db: ctx.database.clone(),
    }
}

fn key(entity_id: &str) -> traces::TraceKey {
    traces::TraceKey {
        entity_id: entity_id.to_string(),
        started_unix: pipeline_started(),
        finished_unix: pipeline_started() + 600,
    }
}

struct Span<'a> {
    unix: i64,
    trace_id: &'a str,
    span_id: &'a str,
    name: &'a str,
    duration_nano: u64,
    has_error: bool,
    attributes: &'a [(&'a str, &'a str)],
}

async fn seed_span(ctx: &TenantDatabase, span: Span<'_>) {
    let Span {
        unix,
        trace_id,
        span_id,
        name,
        duration_nano,
        has_error,
        attributes,
    } = span;
    let map = attributes
        .iter()
        .map(|(k, v)| format!("'{k}', '{v}'"))
        .collect::<Vec<_>>()
        .join(", ");

    ctx.execute(&format!(
        "INSERT INTO signoz_index_v3 \
         (ts_bucket_start, timestamp, trace_id, span_id, name, duration_nano, has_error, attributes_string) \
         VALUES ({}, toDateTime64({unix}, 9), '{trace_id}', '{span_id}', '{name}', {duration_nano}, {}, map({map}))",
        bucket(unix),
        u8::from(has_error),
    ))
    .await;
}

async fn seeded_pipeline() -> TenantDatabase {
    seeded_pipeline_on(SIGNOZ_INDEX_DDL, "4bf92f3577b34da6a3ce929d0e0e4736").await
}

async fn seeded_pipeline_on(ddl: &str, trace_id: &str) -> TenantDatabase {
    let ctx = TenantDatabase::new(ddl).await;
    create_orbit_reader(&ctx).await;

    seed_span(
        &ctx,
        Span {
            unix: pipeline_started(),
            trace_id,
            span_id: "00f067aa0ba902b7",
            name: "pipeline: main",
            duration_nano: 412_000_000,
            has_error: false,
            attributes: &[("cicd.pipeline.run.id", "3000")],
        },
    )
    .await;
    seed_span(
        &ctx,
        Span {
            unix: pipeline_started() + 10,
            trace_id,
            span_id: "00f067aa0ba902b8",
            name: "job: rspec",
            duration_nano: 118_000_000,
            has_error: true,
            attributes: &[("cicd.pipeline.task.run.id", "4000")],
        },
    )
    .await;

    ctx
}

async fn fetch(
    ctx: &TenantDatabase,
    lookup: TraceLookup,
    keys: &[traces::TraceKey],
) -> HashMap<String, String> {
    TenantTraces::new()
        .fetch(&route(ctx), lookup, keys, QUERY_TIMEOUT)
        .await
        .expect("lookup should succeed against a real ClickHouse")
}

#[tokio::test]
async fn resolves_a_pipeline_trace_id_from_clickhouse() {
    let ctx = seeded_pipeline().await;

    let rows = fetch(&ctx, TraceLookup::PipelineTraceId, &[key("3000")]).await;

    assert_eq!(
        rows.get("3000").map(String::as_str),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
}

#[tokio::test]
async fn aggregates_duration_and_errors_across_a_trace() {
    let ctx = seeded_pipeline().await;

    let durations = fetch(&ctx, TraceLookup::PipelineTraceDuration, &[key("3000")]).await;
    let errors = fetch(&ctx, TraceLookup::PipelineTraceErrorCount, &[key("3000")]).await;

    assert_eq!(durations.get("3000").map(String::as_str), Some("412000000"));
    assert_eq!(errors.get("3000").map(String::as_str), Some("1"));
}

#[tokio::test]
async fn resolves_a_job_span_by_its_own_attribute() {
    let ctx = seeded_pipeline().await;

    let rows = fetch(&ctx, TraceLookup::JobSpanId, &[key("4000")]).await;

    assert_eq!(
        rows.get("4000").map(String::as_str),
        Some("00f067aa0ba902b8")
    );
}

async fn seed_command_span(ctx: &TenantDatabase, span_id: &str, pipeline_id: &str, job_id: &str) {
    seed_span(
        ctx,
        Span {
            unix: pipeline_started() + 15,
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736",
            span_id,
            name: "bundle exec rspec",
            duration_nano: 900_000_000,
            has_error: true,
            attributes: &[
                ("cicd.pipeline.run.id", pipeline_id),
                ("cicd.pipeline.task.run.id", job_id),
            ],
        },
    )
    .await;
}

#[tokio::test]
async fn a_command_span_is_never_taken_for_the_job_or_pipeline_span() {
    let ctx = seeded_pipeline().await;
    seed_command_span(&ctx, "c0mmand0000000a2", "3000", "4000").await;

    let span_ids = fetch(&ctx, TraceLookup::JobSpanId, &[key("4000")]).await;
    let job_durations = fetch(&ctx, TraceLookup::JobSpanDuration, &[key("4000")]).await;
    let pipeline_durations = fetch(&ctx, TraceLookup::PipelineTraceDuration, &[key("3000")]).await;

    assert_eq!(
        span_ids.get("4000").map(String::as_str),
        Some("00f067aa0ba902b8")
    );
    assert_eq!(
        job_durations.get("4000").map(String::as_str),
        Some("118000000")
    );
    assert_eq!(
        pipeline_durations.get("3000").map(String::as_str),
        Some("412000000")
    );
}

#[tokio::test]
async fn a_running_job_with_only_command_spans_resolves_to_nothing() {
    let ctx = TenantDatabase::new(SIGNOZ_INDEX_DDL).await;
    create_orbit_reader(&ctx).await;
    seed_command_span(&ctx, "c0mmand0000000a1", "3002", "4001").await;
    seed_command_span(&ctx, "c0mmand0000000a2", "3002", "4001").await;

    for (lookup, id) in [
        (TraceLookup::JobSpanId, "4001"),
        (TraceLookup::JobSpanDuration, "4001"),
        (TraceLookup::PipelineTraceId, "3002"),
        (TraceLookup::PipelineTraceDuration, "3002"),
        (TraceLookup::PipelineTraceErrorCount, "3002"),
    ] {
        let rows = fetch(&ctx, lookup, &[key(id)]).await;
        assert!(
            rows.is_empty(),
            "{lookup:?} resolved from command spans: {rows:?}"
        );
    }
}

#[tokio::test]
async fn a_pipeline_with_no_spans_returns_no_rows() {
    let ctx = seeded_pipeline().await;

    let rows = fetch(&ctx, TraceLookup::PipelineTraceId, &[key("9999")]).await;

    assert!(rows.is_empty());
}

#[tokio::test]
async fn every_requested_id_is_resolved_in_one_query() {
    let ctx = seeded_pipeline().await;
    seed_span(
        &ctx,
        Span {
            unix: pipeline_started() + 20,
            trace_id: "9f8e7d6c5b4a39281706f5e4d3c2b1a0",
            span_id: "11a2b3c4d5e6f708",
            name: "pipeline: main",
            duration_nano: 90_000_000,
            has_error: false,
            attributes: &[("cicd.pipeline.run.id", "3001")],
        },
    )
    .await;

    let rows = fetch(
        &ctx,
        TraceLookup::PipelineTraceId,
        &[key("3000"), key("3001")],
    )
    .await;

    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.get("3000").map(String::as_str),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
    assert_eq!(
        rows.get("3001").map(String::as_str),
        Some("9f8e7d6c5b4a39281706f5e4d3c2b1a0")
    );
}

#[tokio::test]
async fn a_span_outside_the_time_window_is_not_returned() {
    let ctx = seeded_pipeline().await;
    let stale = traces::TraceKey {
        entity_id: "3000".to_string(),
        started_unix: pipeline_started() - 86_400 * 10,
        finished_unix: pipeline_started() - 86_400 * 9,
    };

    let rows = fetch(&ctx, TraceLookup::PipelineTraceId, &[stale]).await;

    assert!(rows.is_empty());
}

#[tokio::test]
async fn a_lookup_succeeds_as_the_provisioned_reader() {
    let ctx = seeded_pipeline().await;

    let rows = TenantTraces::new()
        .fetch(
            &route(&ctx),
            TraceLookup::PipelineTraceId,
            &[key("3000")],
            QUERY_TIMEOUT,
        )
        .await
        .expect("a query as the provisioned reader must not be rejected by its own profile");

    assert!(!rows.is_empty(), "the profile rejected the query");
}

#[tokio::test]
async fn values_resolve_to_their_declared_column_types() {
    let ctx = seeded_pipeline().await;

    let durations = fetch(&ctx, TraceLookup::PipelineTraceDuration, &[key("3000")]).await;
    let raw = durations.get("3000").cloned().expect("a duration");

    assert_eq!(
        TraceLookup::PipelineTraceDuration.column_value(raw),
        Some(ColumnValue::Int64(412_000_000))
    );
}

#[tokio::test]
async fn a_table_without_the_promoted_columns_falls_back_to_the_attribute_map() {
    let ctx = seeded_pipeline().await;
    let traces = TenantTraces::new();

    let first = traces
        .fetch(
            &route(&ctx),
            TraceLookup::PipelineTraceId,
            &[key("3000")],
            QUERY_TIMEOUT,
        )
        .await
        .expect("the missing column must not surface as an error");
    let second = traces
        .fetch(
            &route(&ctx),
            TraceLookup::JobSpanId,
            &[key("4000")],
            QUERY_TIMEOUT,
        )
        .await
        .expect("the cached fallback must keep working");

    assert_eq!(
        first.get("3000").map(String::as_str),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
    assert_eq!(
        second.get("4000").map(String::as_str),
        Some("00f067aa0ba902b8")
    );
}

#[tokio::test]
async fn a_table_with_the_promoted_columns_is_filtered_on_them() {
    let ctx = TenantDatabase::new(SIGNOZ_INDEX_WITH_PROMOTED_CI_IDS_DDL).await;
    create_orbit_reader(&ctx).await;
    ctx.execute(&format!(
        "INSERT INTO signoz_index_v3 \
         (ts_bucket_start, timestamp, trace_id, span_id, name, duration_nano, has_error, \
          attributes_string, `attribute_string_cicd$$pipeline$$run$$id`) \
         VALUES ({}, toDateTime64({}, 9), '4bf92f3577b34da6a3ce929d0e0e4736', \
                 '00f067aa0ba902b7', 'pipeline: main', 1, 0, map(), '3000')",
        bucket(pipeline_started()),
        pipeline_started(),
    ))
    .await;

    let rows = fetch(&ctx, TraceLookup::PipelineTraceId, &[key("3000")]).await;

    assert_eq!(
        rows.get("3000").map(String::as_str),
        Some("4bf92f3577b34da6a3ce929d0e0e4736"),
        "the id is only in the promoted column, so the attribute map cannot have matched"
    );
}

#[tokio::test]
async fn a_promoted_column_populated_from_the_map_resolves_every_lookup() {
    let ctx = seeded_pipeline_on(
        SIGNOZ_INDEX_WITH_PROMOTED_CI_IDS_DDL,
        "4bf92f3577b34da6a3ce929d0e0e4736",
    )
    .await;

    let trace = fetch(&ctx, TraceLookup::PipelineTraceId, &[key("3000")]).await;
    let errors = fetch(&ctx, TraceLookup::PipelineTraceErrorCount, &[key("3000")]).await;
    let job = fetch(&ctx, TraceLookup::JobSpanDuration, &[key("4000")]).await;

    assert_eq!(
        trace.get("3000").map(String::as_str),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
    assert_eq!(errors.get("3000").map(String::as_str), Some("1"));
    assert_eq!(job.get("4000").map(String::as_str), Some("118000000"));
}

async fn stub_provisioner(routes: Vec<TenantRoute>) -> String {
    let body = serde_json::json!({
        "clickhouse_hosts": routes
            .iter()
            .map(|route| serde_json::json!({
                "group_id": route.group_id,
                "scheme": route.scheme,
                "host": route.host,
                "port": route.port,
                "username": route.username,
                "password": route.password,
                "traces_db": route.traces_db,
            }))
            .collect::<Vec<_>>(),
    });
    let app = axum::Router::new().route(
        "/api/v1/orbit/clickhouse_hosts",
        axum::routing::get(move || {
            let body = body.clone();
            async move { axum::Json(body) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stub provisioner");
    let address = listener.local_addr().expect("stub provisioner address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("stub provisioner");
    });
    format!("http://{address}")
}

fn enable_gitlab_observability_columns() {
    static ENABLED: std::sync::Once = std::sync::Once::new();
    ENABLED.call_once(|| {
        orbit_server_config::features::init(
            [(
                orbit_server_config::Feature::GitlabObservabilityColumns,
                orbit_server_config::features::FeatureScope {
                    enabled: true,
                    namespaces: Vec::new(),
                },
            )]
            .into_iter()
            .collect(),
        );
    });
}

fn service(provisioner_url: String) -> ObservabilityService {
    enable_gitlab_observability_columns();
    ObservabilityService::new(&ObservabilityResolverSettings {
        provisioner_url,
        provisioner_api_key: "key".to_string(),
        host_map_refresh_seconds: 300,
        host_map_retry_after_seconds: 30,
        request_timeout_seconds: 5,
        query_timeout_seconds: 15,
        allow_plain_http_tenant_routes: true,
    })
    .expect("service")
}

fn pipeline_row(traversal_path: &str, id: i64) -> PropertyRow {
    let mut row = PropertyRow::new();
    row.insert("id".into(), ColumnValue::Int64(id));
    row.insert(
        "traversal_path".into(),
        ColumnValue::String(traversal_path.into()),
    );
    row.insert("created_at".into(), ColumnValue::Int64(pipeline_started()));
    row.insert(
        "finished_at".into(),
        ColumnValue::Int64(pipeline_started() + 600),
    );
    row
}

#[tokio::test]
async fn resolve_batch_routes_each_row_to_its_own_tenant() {
    let east = seeded_pipeline_on(SIGNOZ_INDEX_DDL, "4bf92f3577b34da6a3ce929d0e0e4736").await;
    let west = seeded_pipeline_on(SIGNOZ_INDEX_DDL, "9f8e7d6c5b4a39281706f5e4d3c2b1a0").await;
    let provisioner = stub_provisioner(vec![
        route_for_group(&east, "12345"),
        route_for_group(&west, "67890"),
    ])
    .await;

    let rows = [
        pipeline_row("1/9970/12345/", 3000),
        pipeline_row("1/9970/67890/55555/", 3000),
        pipeline_row("1/8888/", 3000),
    ];
    let row_refs: Vec<&PropertyRow> = rows.iter().collect();

    let resolved = service(provisioner)
        .resolve_batch(
            traces::PIPELINE_TRACE_ID,
            &row_refs,
            &ResolverContext::default(),
        )
        .await
        .expect("resolution never fails the page");

    assert_eq!(
        resolved,
        vec![
            Some(ColumnValue::String(
                "4bf92f3577b34da6a3ce929d0e0e4736".into()
            )),
            Some(ColumnValue::String(
                "9f8e7d6c5b4a39281706f5e4d3c2b1a0".into()
            )),
            None,
        ],
        "the same pipeline id on two tenants must resolve against each tenant's own table"
    );
}

#[tokio::test]
async fn resolve_batch_returns_typed_values_end_to_end() {
    let ctx = seeded_pipeline().await;
    let provisioner = stub_provisioner(vec![route(&ctx)]).await;
    let row = pipeline_row("1/9970/12345/", 3000);

    let resolved = service(provisioner)
        .resolve_batch(
            traces::PIPELINE_TRACE_DURATION,
            &[&row],
            &ResolverContext::default(),
        )
        .await
        .expect("resolution never fails the page");

    assert_eq!(resolved, vec![Some(ColumnValue::Int64(412_000_000))]);
}
