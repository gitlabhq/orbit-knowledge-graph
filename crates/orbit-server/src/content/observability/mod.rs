pub mod client_pool;
pub mod host_map;
pub mod rows;
pub mod traces;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use circuit_breaker::{CircuitBreaker, CircuitBreakerError, CircuitConfig, NoopObserver};
use clickhouse_client::ClickHouseError;
use orbit_arrow::ColumnValue;
use orbit_log_fields::warn;
use orbit_server_config::ObservabilityResolverSettings;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::pipeline::PipelineError;
use query_engine::shared::content::{ColumnResolver, PropertyRow, ResolverContext};

use host_map::{TenantHostMap, TenantRoute};
use traces::{TenantTraces, TraceKey, TraceLookup};

pub const SERVICE_NAME: &str = "observability";

fn gated_namespace(traversal_path: &TraversalPath) -> Option<i64> {
    traversal_path.top_level_namespace_id()
}

fn enabled_for_path(traversal_path: &TraversalPath) -> bool {
    orbit_server_config::features::enabled_for(
        orbit_server_config::Feature::ObservabilityColumns,
        gated_namespace(traversal_path),
    )
}

#[derive(Debug, thiserror::Error)]
pub enum LookupError {
    #[error("tenant query timed out")]
    TimedOut,
    #[error(transparent)]
    ClickHouse(#[from] ClickHouseError),
}

impl LookupError {
    fn trips_the_breaker(&self) -> bool {
        match self {
            Self::TimedOut => true,
            Self::ClickHouse(e) => e.is_unavailable(),
        }
    }
}

async fn bounded<T>(
    timeout: Duration,
    fetch: impl Future<Output = Result<T, ClickHouseError>>,
) -> Result<T, LookupError> {
    match tokio::time::timeout(timeout, fetch).await {
        Ok(result) => result.map_err(LookupError::from),
        Err(_) => Err(LookupError::TimedOut),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RouteIdentity {
    url: String,
    database: String,
    username: String,
}

impl RouteIdentity {
    fn of(route: &TenantRoute) -> Self {
        Self {
            url: route.url(),
            database: route.traces_db.clone(),
            username: route.username.clone(),
        }
    }
}

pub type TenantBatch = (TenantRoute, Vec<TraceKey>);
pub type RowKey = Option<(RouteIdentity, String)>;

pub fn batch_by_route(
    rows: Vec<Option<(TenantRoute, TraceKey)>>,
) -> (Vec<RowKey>, HashMap<RouteIdentity, TenantBatch>) {
    let mut row_keys = Vec::with_capacity(rows.len());
    let mut batches: HashMap<RouteIdentity, TenantBatch> = HashMap::new();

    for row in rows {
        let Some((route, key)) = row else {
            row_keys.push(None);
            continue;
        };
        let identity = RouteIdentity::of(&route);
        let batch = batches
            .entry(identity.clone())
            .or_insert_with(|| (route, Vec::new()));
        if !batch
            .1
            .iter()
            .any(|existing| existing.entity_id == key.entity_id)
        {
            batch.1.push(key.clone());
        }
        row_keys.push(Some((identity, key.entity_id)));
    }

    (row_keys, batches)
}

#[derive(Default)]
struct TenantBreakers {
    by_route: RwLock<HashMap<RouteIdentity, CircuitBreaker>>,
}

impl TenantBreakers {
    fn for_route(&self, identity: &RouteIdentity) -> CircuitBreaker {
        if let Some(breaker) = self
            .by_route
            .read()
            .expect("tenant breakers poisoned")
            .get(identity)
        {
            return breaker.clone();
        }

        self.by_route
            .write()
            .expect("tenant breakers poisoned")
            .entry(identity.clone())
            .or_insert_with(|| {
                CircuitBreaker::new(
                    SERVICE_NAME,
                    CircuitConfig::default(),
                    Arc::new(NoopObserver),
                )
            })
            .clone()
    }

    fn retain(&self, live: &[TenantRoute]) {
        let identities: HashSet<RouteIdentity> = live.iter().map(RouteIdentity::of).collect();
        self.by_route
            .write()
            .expect("tenant breakers poisoned")
            .retain(|identity, _| identities.contains(identity));
    }
}

pub struct ObservabilityService {
    host_map: TenantHostMap,
    traces: TenantTraces,
    breakers: TenantBreakers,
    query_timeout: Duration,
}

impl ObservabilityService {
    pub fn new(settings: &ObservabilityResolverSettings) -> Result<Self, reqwest::Error> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(settings.request_timeout_seconds))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;

        Ok(Self {
            host_map: TenantHostMap::new(
                client,
                settings.provisioner_url.clone(),
                settings.provisioner_api_key.clone(),
                Duration::from_secs(settings.host_map_refresh_seconds),
                Duration::from_secs(settings.host_map_retry_after_seconds),
                settings.allow_plain_http_tenant_routes,
            ),
            traces: TenantTraces::new(),
            breakers: TenantBreakers::default(),
            query_timeout: Duration::from_secs(settings.query_timeout_seconds),
        })
    }

    async fn route_for(&self, props: &PropertyRow) -> Option<TenantRoute> {
        let traversal_path = props
            .get("traversal_path")
            .and_then(|value| value.coerce::<String>())?;

        let traversal_path = TraversalPath::new_unchecked(traversal_path);

        if !enabled_for_path(&traversal_path) {
            return None;
        }

        self.host_map.route_for(&traversal_path).await
    }

    async fn evict_departed_tenants(&self) {
        let live = self.host_map.live_routes().await;
        self.traces.retain_routes(&live);
        self.breakers.retain(&live);
    }

    async fn resolve_tenant(
        &self,
        identity: &RouteIdentity,
        route: &TenantRoute,
        lookup: TraceLookup,
        keys: &[TraceKey],
    ) -> Result<HashMap<String, String>, CircuitBreakerError<LookupError>> {
        self.breakers
            .for_route(identity)
            .call_with_filter(
                || bounded(self.query_timeout, self.traces.fetch(route, lookup, keys)),
                LookupError::trips_the_breaker,
            )
            .await
    }
}

#[async_trait]
impl ColumnResolver for ObservabilityService {
    async fn resolve_batch(
        &self,
        lookup: &str,
        rows: &[&PropertyRow],
        _ctx: &ResolverContext,
    ) -> Result<Vec<Option<ColumnValue>>, PipelineError> {
        let Some(trace_lookup) = TraceLookup::from_name(lookup) else {
            warn!(
                safe(QUERY_NAME) = lookup,
                "unknown observability lookup, resolving to null"
            );
            return Ok(vec![None; rows.len()]);
        };

        let mut routed = Vec::with_capacity(rows.len());
        for props in rows {
            let route = self.route_for(props).await;
            routed.push(route.zip(traces::trace_key(props)));
        }
        let (row_keys, batches) = batch_by_route(routed);

        let futures = batches.iter().map(|(identity, (route, keys))| async move {
            let values = match self
                .resolve_tenant(identity, route, trace_lookup, keys)
                .await
            {
                Ok(values) => values,
                Err(e) => {
                    warn!(
                        safe(ERROR_TYPE) = "observability_lookup",
                        safe(QUERY_NAME) = lookup,
                        expanded(ERROR_MESSAGE) = %e,
                        "observability lookup failed, resolving to null for this tenant"
                    );
                    HashMap::new()
                }
            };
            (identity.clone(), values)
        });

        let resolved: HashMap<RouteIdentity, HashMap<String, String>> =
            futures::future::join_all(futures)
                .await
                .into_iter()
                .collect();

        self.evict_departed_tenants().await;

        Ok(row_keys
            .iter()
            .map(|row_key| {
                let (identity, entity_id) = row_key.as_ref()?;
                let raw = resolved.get(identity)?.get(entity_id)?;
                trace_lookup.column_value(raw.clone())
            })
            .collect())
    }
}

pub struct UnavailableObservability;

#[async_trait]
impl ColumnResolver for UnavailableObservability {
    async fn resolve_batch(
        &self,
        _lookup: &str,
        rows: &[&PropertyRow],
        _ctx: &ResolverContext,
    ) -> Result<Vec<Option<ColumnValue>>, PipelineError> {
        Ok(vec![None; rows.len()])
    }
}

pub fn resolver_or_nulls(service: Option<Arc<ObservabilityService>>) -> Arc<dyn ColumnResolver> {
    match service {
        Some(service) => service,
        None => Arc::new(UnavailableObservability),
    }
}

pub fn build(settings: &ObservabilityResolverSettings) -> Option<Arc<ObservabilityService>> {
    match ObservabilityService::new(settings) {
        Ok(service) => Some(Arc::new(service)),
        Err(e) => {
            warn!(
                safe(ERROR_TYPE) = "observability_client_build",
                expanded(ERROR_MESSAGE) = %e,
                "observability resolver disabled, HTTP client construction failed"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(raw: &str) -> TraversalPath {
        TraversalPath::new_unchecked(raw)
    }

    #[test]
    fn the_gate_reads_the_root_namespace_not_the_organization() {
        assert_eq!(gated_namespace(&path("1/9970/12345/")), Some(9970));
        assert_eq!(gated_namespace(&path("1/9970/")), Some(9970));
    }

    #[test]
    fn a_path_without_a_root_namespace_has_none() {
        assert_eq!(gated_namespace(&path("1/")), None);
        assert_eq!(gated_namespace(&path("")), None);
    }

    #[test]
    fn the_gate_is_closed_before_the_flag_is_installed() {
        assert!(!enabled_for_path(&path("1/9970/")));
    }

    #[tokio::test]
    async fn an_unavailable_service_resolves_every_row_to_null() {
        let row = PropertyRow::new();

        let resolved = resolver_or_nulls(None)
            .resolve_batch(
                traces::PIPELINE_TRACE_ID,
                &[&row, &row],
                &ResolverContext::default(),
            )
            .await
            .expect("an unavailable service must not fail the page");

        assert_eq!(resolved, vec![None, None]);
    }

    fn route(host: &str, database: &str) -> TenantRoute {
        TenantRoute {
            group_id: database.to_string(),
            scheme: "https".to_string(),
            host: host.to_string(),
            port: "8443".to_string(),
            username: "orbit_reader".to_string(),
            password: "secret".to_string(),
            traces_db: database.to_string(),
        }
    }

    fn key(entity_id: &str) -> TraceKey {
        TraceKey {
            entity_id: entity_id.to_string(),
            started_unix: 1_000_000,
            finished_unix: 1_000_600,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_tenant_times_out_rather_than_holding_the_batch() {
        let never_answers = async {
            tokio::time::sleep(Duration::from_secs(600)).await;
            Ok::<&str, ClickHouseError>("a trace id")
        };

        let resolved = bounded(Duration::from_secs(15), never_answers).await;

        assert!(matches!(resolved, Err(LookupError::TimedOut)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_tenant_that_answers_in_time_resolves_normally() {
        let answers = async { Ok::<&str, ClickHouseError>("a trace id") };

        assert_eq!(
            bounded(Duration::from_secs(15), answers).await.ok(),
            Some("a trace id")
        );
    }

    #[test]
    fn timeouts_and_unavailable_tenants_trip_the_breaker() {
        assert!(LookupError::TimedOut.trips_the_breaker());
        assert!(
            LookupError::ClickHouse(ClickHouseError::CircuitOpen { service: "x" })
                .trips_the_breaker()
        );
        assert!(
            !LookupError::ClickHouse(ClickHouseError::BadResponse {
                status: 400,
                body: "Code: 62. DB::Exception: Syntax error. (SYNTAX_ERROR)".to_string(),
            })
            .trips_the_breaker(),
            "a bad query is not a sign the tenant is down"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_timeouts_open_the_tenant_breaker() {
        let breakers = TenantBreakers::default();
        let identity = RouteIdentity::of(&route("a", "db"));

        for _ in 0..CircuitConfig::default().failure_threshold {
            let _ = breakers
                .for_route(&identity)
                .call_with_filter(
                    || async { Err::<(), _>(LookupError::TimedOut) },
                    LookupError::trips_the_breaker,
                )
                .await;
        }

        let next = breakers
            .for_route(&identity)
            .call_with_filter(
                || async { Ok::<(), LookupError>(()) },
                LookupError::trips_the_breaker,
            )
            .await;
        assert!(matches!(next, Err(e) if e.is_open()));
    }

    #[test]
    fn rows_for_the_same_database_on_different_hosts_stay_in_separate_batches() {
        let east = route("ch-east.o11y.example", "shared_signoz_traces");
        let west = route("ch-west.o11y.example", "shared_signoz_traces");

        let (row_keys, batches) = batch_by_route(vec![
            Some((east.clone(), key("1"))),
            Some((west.clone(), key("2"))),
            None,
        ]);

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[&RouteIdentity::of(&east)].1, vec![key("1")]);
        assert_eq!(batches[&RouteIdentity::of(&west)].1, vec![key("2")]);
        assert_eq!(
            row_keys,
            vec![
                Some((RouteIdentity::of(&east), "1".to_string())),
                Some((RouteIdentity::of(&west), "2".to_string())),
                None,
            ]
        );
    }

    #[test]
    fn a_repeated_entity_is_queried_once_per_tenant() {
        let tenant = route("ch.o11y.example", "db");

        let (row_keys, batches) = batch_by_route(vec![
            Some((tenant.clone(), key("1"))),
            Some((tenant, key("1"))),
        ]);

        assert_eq!(batches.values().next().unwrap().1.len(), 1);
        assert_eq!(row_keys.len(), 2, "both rows still get a value");
    }
}
