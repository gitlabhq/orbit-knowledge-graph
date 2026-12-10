use std::collections::HashMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use orbit_log_fields::warn;
use orbit_utils::traversal_path::TraversalPath;
use serde::Deserialize;
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock};
use tokio::time::Instant;

#[derive(Clone, Deserialize, PartialEq, Eq)]
pub struct TenantRoute {
    pub group_id: String,
    pub scheme: String,
    pub host: String,
    pub port: String,
    pub username: String,
    pub password: String,
    pub traces_db: String,
}

impl fmt::Debug for TenantRoute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantRoute")
            .field("group_id", &self.group_id)
            .field("scheme", &self.scheme)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &"[redacted]")
            .field("traces_db", &self.traces_db)
            .finish()
    }
}

impl TenantRoute {
    pub fn url(&self) -> String {
        format!("{}://{}:{}", self.scheme, self.host, self.port)
    }

    fn transport_is_allowed(&self, allow_plain_http: bool) -> bool {
        match self.scheme.as_str() {
            "https" => true,
            "http" => allow_plain_http || self.host_is_loopback(),
            _ => false,
        }
    }

    fn host_is_loopback(&self) -> bool {
        let host = self.host.trim_start_matches('[').trim_end_matches(']');
        host.eq_ignore_ascii_case("localhost")
            || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
    }
}

#[derive(Debug, Deserialize)]
struct HostMapResponse {
    clickhouse_hosts: Vec<serde_json::Value>,
}

pub type TenantRoutes = Arc<HashMap<String, TenantRoute>>;

pub fn namespace_ids_nearest_first(traversal_path: &TraversalPath) -> Vec<String> {
    let mut ids: Vec<String> = traversal_path
        .segments()
        .skip(1)
        .map(|segment| segment.to_string())
        .collect();
    ids.reverse();
    ids
}

fn usable_routes(
    entries: Vec<serde_json::Value>,
    allow_plain_http: bool,
) -> HashMap<String, TenantRoute> {
    entries
        .into_iter()
        .filter_map(|entry| match serde_json::from_value::<TenantRoute>(entry) {
            Ok(route) if route.transport_is_allowed(allow_plain_http) => {
                Some((route.group_id.clone(), route))
            }
            Ok(route) => {
                warn!(
                    safe(ERROR_TYPE) = "host_map_insecure_route",
                    safe(GL_NAMESPACE_ID) = route.group_id.as_str(),
                    "skipping an observability tenant route that is not https to a remote host"
                );
                None
            }
            Err(e) => {
                warn!(
                    safe(ERROR_TYPE) = "host_map_malformed_route",
                    expanded(ERROR_MESSAGE) = %e,
                    "skipping a malformed observability tenant route"
                );
                None
            }
        })
        .collect()
}

pub struct TenantHostMap {
    shared: Arc<SharedHostMap>,
}

struct SharedHostMap {
    client: reqwest::Client,
    provisioner_url: String,
    api_key: String,
    refresh_after: Duration,
    retry_after: Duration,
    allow_plain_http: bool,
    cache: RwLock<Option<CachedRoutes>>,
    single_flight: Arc<Mutex<()>>,
}

struct CachedRoutes {
    routes: TenantRoutes,
    usable_until: Instant,
    retry_fetch_at: Instant,
}

impl CachedRoutes {
    fn is_fresh(&self, now: Instant) -> bool {
        now < self.usable_until
    }

    fn may_retry(&self, now: Instant) -> bool {
        now >= self.retry_fetch_at
    }
}

enum CacheState {
    Cold,
    Usable(TenantRoutes),
    Stale(TenantRoutes),
}

impl TenantHostMap {
    pub fn new(
        client: reqwest::Client,
        provisioner_url: String,
        api_key: String,
        refresh_after: Duration,
        retry_after: Duration,
        allow_plain_http: bool,
    ) -> Self {
        Self {
            shared: Arc::new(SharedHostMap {
                client,
                provisioner_url: provisioner_url.trim_end_matches('/').to_string(),
                api_key,
                refresh_after,
                retry_after,
                allow_plain_http,
                cache: RwLock::new(None),
                single_flight: Arc::new(Mutex::new(())),
            }),
        }
    }

    pub async fn route_for(&self, traversal_path: &TraversalPath) -> Option<TenantRoute> {
        let routes = self.routes().await?;
        namespace_ids_nearest_first(traversal_path)
            .into_iter()
            .find_map(|id| routes.get(&id).cloned())
    }

    pub async fn live_routes(&self) -> Vec<TenantRoute> {
        let cache = self.shared.cache.read().await;
        let Some(cached) = cache.as_ref() else {
            return Vec::new();
        };

        cached.routes.values().cloned().collect()
    }

    async fn routes(&self) -> Option<TenantRoutes> {
        match self.shared.state().await {
            CacheState::Usable(routes) => Some(routes),
            CacheState::Stale(routes) => {
                self.refresh_in_background();
                Some(routes)
            }
            CacheState::Cold => {
                let in_flight = Arc::clone(&self.shared.single_flight).lock_owned().await;
                self.shared.refresh(in_flight).await
            }
        }
    }

    fn refresh_in_background(&self) {
        let Ok(in_flight) = Arc::clone(&self.shared.single_flight).try_lock_owned() else {
            return;
        };
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            shared.refresh(in_flight).await;
        });
    }
}

impl SharedHostMap {
    async fn state(&self) -> CacheState {
        let now = Instant::now();
        let cache = self.cache.read().await;
        match cache.as_ref() {
            None => CacheState::Cold,
            Some(cached) if cached.is_fresh(now) || !cached.may_retry(now) => {
                CacheState::Usable(Arc::clone(&cached.routes))
            }
            Some(cached) => CacheState::Stale(Arc::clone(&cached.routes)),
        }
    }

    async fn refresh(&self, _in_flight: OwnedMutexGuard<()>) -> Option<TenantRoutes> {
        if let CacheState::Usable(routes) = self.state().await {
            return Some(routes);
        }

        match self.fetch().await {
            Ok(routes) => {
                let routes: TenantRoutes = Arc::new(routes);
                self.store(Arc::clone(&routes), self.refresh_after).await;
                Some(routes)
            }
            Err(e) => {
                warn!(
                    safe(ERROR_TYPE) = "host_map_refresh",
                    expanded(ERROR_MESSAGE) = %e,
                    "observability host map refresh failed"
                );
                self.defer_retry().await
            }
        }
    }

    async fn defer_retry(&self) -> Option<TenantRoutes> {
        let now = Instant::now();
        let mut cache = self.cache.write().await;

        let cached = cache.get_or_insert_with(|| CachedRoutes {
            routes: Arc::new(HashMap::new()),
            usable_until: now,
            retry_fetch_at: now,
        });
        cached.retry_fetch_at = now + self.retry_after;

        Some(Arc::clone(&cached.routes))
    }

    async fn store(&self, routes: TenantRoutes, refresh_after: Duration) {
        let now = Instant::now();
        *self.cache.write().await = Some(CachedRoutes {
            routes,
            usable_until: now + refresh_after,
            retry_fetch_at: now,
        });
    }

    async fn fetch(&self) -> Result<HashMap<String, TenantRoute>, reqwest::Error> {
        let response: HostMapResponse = self
            .client
            .get(format!(
                "{}/api/v1/orbit/clickhouse_hosts",
                self.provisioner_url
            ))
            .header("X-API-Key", &self.api_key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        Ok(usable_routes(
            response.clickhouse_hosts,
            self.allow_plain_http,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Json;
    use axum::Router;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;

    fn route(group_id: &str) -> TenantRoute {
        TenantRoute {
            group_id: group_id.to_string(),
            scheme: "http".to_string(),
            host: "10.0.1.5".to_string(),
            port: "8123".to_string(),
            username: "orbit_reader".to_string(),
            password: "secret".to_string(),
            traces_db: format!("{group_id}_signoz_traces"),
        }
    }

    fn host_map() -> TenantHostMap {
        host_map_at("https://provisioner.internal")
    }

    fn host_map_at(provisioner_url: &str) -> TenantHostMap {
        host_map_refreshing_after(provisioner_url, Duration::from_secs(300))
    }

    fn host_map_refreshing_after(provisioner_url: &str, refresh_after: Duration) -> TenantHostMap {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        TenantHostMap::new(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap(),
            provisioner_url.to_string(),
            "key".to_string(),
            refresh_after,
            Duration::from_secs(30),
            false,
        )
    }

    fn entry(group_id: &str, scheme: &str, host: &str) -> serde_json::Value {
        serde_json::json!({
            "group_id": group_id,
            "scheme": scheme,
            "host": host,
            "port": "8123",
            "username": "orbit_reader",
            "password": "secret",
            "traces_db": format!("{group_id}_signoz_traces"),
        })
    }

    async fn a_provisioner_that_answers_once_then_fails(fetches: Arc<AtomicUsize>) -> String {
        let app = Router::new().route(
            "/api/v1/orbit/clickhouse_hosts",
            get(move || {
                let fetches = Arc::clone(&fetches);
                async move {
                    if fetches.fetch_add(1, Ordering::SeqCst) == 0 {
                        Json(serde_json::json!({
                            "clickhouse_hosts": [entry("12345", "http", "127.0.0.1")]
                        }))
                        .into_response()
                    } else {
                        StatusCode::INTERNAL_SERVER_ERROR.into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}")
    }

    async fn a_provisioner_that_never_answers() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        format!("http://{address}")
    }

    fn path(raw: &str) -> TraversalPath {
        TraversalPath::new_unchecked(raw)
    }

    #[test]
    fn namespace_ids_are_returned_nearest_first() {
        assert_eq!(
            namespace_ids_nearest_first(&path("1/9970/12345/67890/")),
            vec!["67890", "12345", "9970"]
        );
    }

    #[test]
    fn the_organization_segment_is_never_a_candidate_group() {
        assert_eq!(
            namespace_ids_nearest_first(&path("1/9970/")),
            vec!["9970"],
            "the first segment is the organization, not a group"
        );
        assert!(namespace_ids_nearest_first(&path("1/")).is_empty());
    }

    #[test]
    fn an_empty_path_yields_no_ids() {
        assert!(namespace_ids_nearest_first(&path("")).is_empty());
        assert!(namespace_ids_nearest_first(&path("/")).is_empty());
    }

    #[test]
    fn a_path_without_a_trailing_slash_still_parses() {
        assert_eq!(
            namespace_ids_nearest_first(&path("1/9970/12345")),
            vec!["12345", "9970"]
        );
    }

    #[test]
    fn debug_output_never_carries_the_password() {
        let rendered = format!("{:?}", route("12345"));

        assert!(!rendered.contains("secret"), "{rendered}");
        assert!(rendered.contains("[redacted]"));
    }

    #[test]
    fn route_url_is_built_from_the_advertised_scheme_and_port() {
        assert_eq!(route("12345").url(), "http://10.0.1.5:8123");

        let mut tls = route("12345");
        tls.scheme = "https".to_string();
        tls.port = "8443".to_string();
        assert_eq!(tls.url(), "https://10.0.1.5:8443");
    }

    #[tokio::test]
    async fn a_fresh_map_is_served_without_refetching() {
        let map = host_map();
        map.shared
            .store(
                Arc::new(HashMap::from([("12345".to_string(), route("12345"))])),
                Duration::from_secs(300),
            )
            .await;

        assert!(matches!(map.shared.state().await, CacheState::Usable(_)));
    }

    #[tokio::test]
    async fn an_expired_map_is_not_served_as_fresh() {
        let map = host_map();
        map.shared
            .store(
                Arc::new(HashMap::from([("12345".to_string(), route("12345"))])),
                Duration::ZERO,
            )
            .await;

        assert!(!matches!(map.shared.state().await, CacheState::Usable(_)));
    }

    #[tokio::test]
    async fn a_cold_start_against_a_down_provisioner_defers_the_retry() {
        let map = host_map();

        assert!(
            map.shared.defer_retry().await.is_some(),
            "an empty map is still a map"
        );
        assert!(
            matches!(map.shared.state().await, CacheState::Usable(_)),
            "without a recorded retry every query would wait out the request timeout"
        );
    }

    #[tokio::test]
    async fn live_routes_lists_every_tenant_in_the_map() {
        let map = host_map();
        map.shared
            .store(
                Arc::new(HashMap::from([
                    ("9970".to_string(), route("9970")),
                    ("12345".to_string(), route("12345")),
                ])),
                Duration::from_secs(300),
            )
            .await;

        let mut group_ids: Vec<String> = map
            .live_routes()
            .await
            .into_iter()
            .map(|route| route.group_id)
            .collect();
        group_ids.sort();

        assert_eq!(group_ids, vec!["12345", "9970"]);
    }

    #[tokio::test]
    async fn a_failed_refresh_serves_the_stale_map_and_defers_the_next_attempt() {
        let map = host_map();
        map.shared
            .store(
                Arc::new(HashMap::from([("12345".to_string(), route("12345"))])),
                Duration::ZERO,
            )
            .await;

        assert!(map.shared.defer_retry().await.is_some());
        assert!(
            matches!(map.shared.state().await, CacheState::Usable(_)),
            "a deferred retry should keep serving the stale map rather than refetching"
        );
    }

    #[tokio::test]
    async fn an_organization_id_matching_a_provisioned_group_does_not_resolve() {
        let map = host_map();
        map.shared
            .store(
                Arc::new(HashMap::from([("12345".to_string(), route("12345"))])),
                Duration::from_secs(300),
            )
            .await;

        assert!(
            map.route_for(&path("12345/88888/")).await.is_none(),
            "matched a tenant through the organization segment"
        );
    }

    #[tokio::test]
    async fn the_nearest_provisioned_ancestor_wins() {
        let map = host_map();
        map.shared
            .store(
                Arc::new(HashMap::from([
                    ("9970".to_string(), route("9970")),
                    ("12345".to_string(), route("12345")),
                ])),
                Duration::from_secs(300),
            )
            .await;

        let resolved = map
            .route_for(&path("1/9970/12345/67890/"))
            .await
            .expect("route");

        assert_eq!(resolved.group_id, "12345");
    }

    #[tokio::test]
    async fn a_path_with_no_provisioned_ancestor_resolves_to_nothing() {
        let map = host_map();
        map.shared
            .store(
                Arc::new(HashMap::from([("9970".to_string(), route("9970"))])),
                Duration::from_secs(300),
            )
            .await;

        assert!(map.route_for(&path("1/8888/7777/")).await.is_none());
    }

    #[test]
    fn https_routes_and_loopback_http_routes_are_kept() {
        let routes = usable_routes(
            vec![
                entry("1", "https", "ch.o11y.example"),
                entry("2", "http", "127.0.0.1"),
                entry("3", "http", "localhost"),
                entry("4", "http", "[::1]"),
            ],
            false,
        );

        let mut kept: Vec<&str> = routes.keys().map(String::as_str).collect();
        kept.sort();
        assert_eq!(kept, vec!["1", "2", "3", "4"]);
    }

    #[test]
    fn plain_http_to_a_remote_host_is_refused() {
        let routes = usable_routes(
            vec![
                entry("1", "http", "10.0.1.5"),
                entry("2", "http", "ch.o11y.internal"),
                entry("3", "ftp", "localhost"),
            ],
            false,
        );

        assert!(routes.is_empty(), "{routes:?}");
    }

    #[test]
    fn plain_http_to_a_remote_host_is_kept_only_when_explicitly_allowed() {
        let routes = usable_routes(
            vec![
                entry("1", "http", "10.0.1.5"),
                entry("2", "ftp", "10.0.1.5"),
            ],
            true,
        );

        assert_eq!(routes.keys().collect::<Vec<_>>(), vec!["1"]);
    }

    #[test]
    fn a_malformed_entry_is_skipped_without_dropping_the_others() {
        let mut broken = entry("1", "https", "ch.o11y.example");
        broken.as_object_mut().unwrap().remove("traces_db");

        let routes = usable_routes(vec![broken, entry("2", "https", "ch.o11y.example")], false);

        assert_eq!(routes.keys().collect::<Vec<_>>(), vec!["2"]);
    }

    #[test]
    fn a_route_without_a_logs_database_still_parses() {
        let routes = usable_routes(vec![entry("1", "https", "ch.o11y.example")], false);

        assert!(routes.contains_key("1"));
    }

    #[tokio::test]
    async fn an_expired_map_is_served_while_the_refresh_runs_in_the_background() {
        let map = host_map_at(&a_provisioner_that_never_answers().await);
        map.shared
            .store(
                Arc::new(HashMap::from([("12345".to_string(), route("12345"))])),
                Duration::ZERO,
            )
            .await;

        let served = tokio::time::timeout(Duration::from_secs(1), map.route_for(&path("1/12345/")))
            .await
            .expect("a stale map must not wait for the provisioner");

        assert_eq!(served.expect("route").group_id, "12345");
        assert!(
            map.shared.single_flight.try_lock().is_err(),
            "the refresh should still be in flight"
        );
    }

    #[tokio::test]
    async fn a_provisioner_error_after_a_good_fetch_keeps_serving_the_fetched_routes() {
        let fetches = Arc::new(AtomicUsize::new(0));
        let provisioner = a_provisioner_that_answers_once_then_fails(Arc::clone(&fetches)).await;
        let map = host_map_refreshing_after(&provisioner, Duration::ZERO);
        let tenant = path("1/12345/");

        let first = map
            .route_for(&tenant)
            .await
            .expect("route from the good fetch");
        let stale = map
            .route_for(&tenant)
            .await
            .expect("stale route during the refresh");
        while fetches.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
        drop(map.shared.single_flight.lock().await);
        let after_failure = map
            .route_for(&tenant)
            .await
            .expect("route after the failed refresh");
        drop(map.shared.single_flight.lock().await);

        assert_eq!(first.group_id, "12345");
        assert_eq!(stale.group_id, "12345");
        assert_eq!(after_failure.group_id, "12345");
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            2,
            "the failed refresh should defer the next fetch"
        );
    }
}
