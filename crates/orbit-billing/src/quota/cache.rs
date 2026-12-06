use std::sync::Arc;
use std::time::{Duration, Instant};

use moka::future::Cache;
use opentelemetry::metrics::ObservableGauge;

use super::client::{FailureReason, QuotaClient, QuotaDecision, QuotaOutcome};
use super::key::{CacheKey, CdotRequest};

#[derive(Clone)]
struct CachedDecision {
    decision: QuotaDecision,
    expires_at: Instant,
}

// Up to 20% jitter below max-age staggers expiry across instances that populate
// their caches from the same CustomersDot response, and never keeps a decision
// longer than CustomersDot allowed, so a limit change applies on time.
fn jittered(ttl: Duration) -> Duration {
    let nanos = ttl.as_nanos() as f64;
    let factor = 0.8_f64 + rand::random::<f64>() * 0.2_f64;
    Duration::from_nanos((nanos * factor).max(0.0) as u64)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum QuotaGateDecision {
    Allow,
    Deny(Option<String>),
    Failed(FailureReason, Option<String>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheOutcome {
    Hit,
    Miss,
}

pub(crate) struct QuotaCache {
    inner: Cache<CacheKey, CachedDecision>,
    client: Arc<QuotaClient>,
    // Kept alive for the lifetime of the cache so the OTel SDK keeps invoking
    // the registered callback. Dropping the handle deregisters the gauge.
    _entries_gauge: ObservableGauge<i64>,
}

impl QuotaCache {
    pub(crate) fn new(client: Arc<QuotaClient>, max_entries: u64) -> Self {
        let inner: Cache<CacheKey, CachedDecision> = Cache::builder()
            .max_capacity(max_entries)
            .expire_after(ExpireByInstant)
            .build();

        let cache_for_gauge = inner.clone();
        let meter = orbit_observability::meter();
        let entries_gauge = orbit_observability::billing::quota::QUOTA_CACHE_ENTRIES
            .build_observable_gauge_i64(&meter, move |observer| {
                observer.observe(cache_for_gauge.entry_count() as i64, &[]);
            });

        Self {
            inner,
            client,
            _entries_gauge: entries_gauge,
        }
    }

    /// Returns the gate decision and whether it was served from cache.
    ///
    /// `Failed` means CDot was unreachable, rejected our credentials, or returned an
    /// unexpected status. The caller denies the request but records the outcome
    /// separately from a CDot `Deny`. Failures are never cached, so the next
    /// request retries CDot.
    pub(crate) async fn check(&self, request: CdotRequest) -> (QuotaGateDecision, CacheOutcome) {
        let key = request.key.clone();

        if let Some(cached) = self.inner.get(&key).await {
            return (gate_from_decision(cached.decision), CacheOutcome::Hit);
        }

        let client = self.client.clone();
        let entry = self
            .inner
            .try_get_with(key, async move {
                let start = Instant::now();
                match client.check(&request).await {
                    QuotaOutcome::Decided { decision, ttl } => {
                        record_cdot_duration(
                            start.elapsed().as_secs_f64(),
                            outcome_label(&decision),
                        );
                        Ok(CachedDecision {
                            decision,
                            expires_at: Instant::now() + jittered(ttl),
                        })
                    }
                    QuotaOutcome::Failed {
                        reason,
                        block_reason,
                    } => {
                        if reason != FailureReason::CircuitOpen {
                            record_cdot_duration(
                                start.elapsed().as_secs_f64(),
                                orbit_observability::billing::quota::values::ERROR,
                            );
                        }
                        Err(CheckFailed(reason, block_reason))
                    }
                }
            })
            .await;

        let gate = match entry {
            Ok(cached) => gate_from_decision(cached.decision),
            Err(e) => QuotaGateDecision::Failed(e.0, e.1.clone()),
        };
        (gate, CacheOutcome::Miss)
    }
}

fn gate_from_decision(decision: QuotaDecision) -> QuotaGateDecision {
    match decision {
        QuotaDecision::Allow => QuotaGateDecision::Allow,
        QuotaDecision::Deny(block_reason) => QuotaGateDecision::Deny(block_reason),
    }
}

fn outcome_label(decision: &QuotaDecision) -> &'static str {
    use orbit_observability::billing::quota::values::{ALLOW, DENY};
    match decision {
        QuotaDecision::Allow => ALLOW,
        QuotaDecision::Deny(_) => DENY,
    }
}

fn record_cdot_duration(secs: f64, outcome: &'static str) {
    use orbit_observability::billing::quota::labels::OUTCOME;
    super::metrics::QUOTA_METRICS
        .cdot_duration
        .record(secs, &[opentelemetry::KeyValue::new(OUTCOME, outcome)]);
}

#[derive(Debug)]
struct CheckFailed(FailureReason, Option<String>);

impl std::fmt::Display for CheckFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("quota check failed")
    }
}

impl std::error::Error for CheckFailed {}

struct ExpireByInstant;

impl moka::Expiry<CacheKey, CachedDecision> for ExpireByInstant {
    fn expire_after_create(
        &self,
        _key: &CacheKey,
        value: &CachedDecision,
        current_time: Instant,
    ) -> Option<Duration> {
        Some(value.expires_at.saturating_duration_since(current_time))
    }

    fn expire_after_read(
        &self,
        _key: &CacheKey,
        value: &CachedDecision,
        current_time: Instant,
        _current_duration: Option<Duration>,
        _last_modified_at: Instant,
    ) -> Option<Duration> {
        Some(value.expires_at.saturating_duration_since(current_time))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quota::client::QuotaAuth;
    use axum::Router;
    use axum::http::StatusCode as AxumStatus;
    use axum::routing::get;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    fn install_crypto() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }

    fn request_with(user: &str) -> CdotRequest {
        CdotRequest {
            key: CacheKey {
                realm: "SaaS".into(),
                user_id: user.into(),
                root_namespace_id: String::new(),
                instance_id: String::new(),
                unique_instance_id: String::new(),
                event_type: "orbit_workflow_completion".into(),
                feature_qualified_name: "orbit_mcp".into(),
            },
            global_user_id: String::new(),
            instance_version: String::new(),
            license_checksum: None,
            correlation_id: String::new(),
        }
    }

    async fn counting_status_server(status: AxumStatus) -> (String, Arc<AtomicUsize>) {
        install_crypto();
        let counter = Arc::new(AtomicUsize::new(0));
        let c = counter.clone();
        let app = Router::new().route(
            crate::constants::CDOT_QUOTA_PATH,
            get(move || {
                let c = c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    status
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), counter)
    }

    #[test]
    fn jitter_never_extends_max_age() {
        let base = Duration::from_secs(600);
        let low = base.mul_f64(0.8);
        for _ in 0..1000 {
            let j = jittered(base);
            assert!(
                j >= low && j <= base,
                "jittered TTL {:?} outside [80%, 100%] of {:?}",
                j,
                base
            );
        }
    }

    #[test]
    fn jitter_keeps_zero_ttl_at_zero() {
        assert_eq!(jittered(Duration::ZERO), Duration::ZERO);
    }

    async fn sequence_server(
        responses: Vec<(AxumStatus, &'static str, &'static str)>,
    ) -> (String, Arc<AtomicUsize>) {
        install_crypto();
        let counter = Arc::new(AtomicUsize::new(0));
        let c = counter.clone();
        let responses = Arc::new(responses);
        let app = Router::new().route(
            crate::constants::CDOT_QUOTA_PATH,
            get(move || {
                let c = c.clone();
                let responses = responses.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    let (status, cache_control, body) = responses[n.min(responses.len() - 1)];
                    (status, [("cache-control", cache_control)], body)
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), counter)
    }

    fn cache_for(url: String) -> QuotaCache {
        let client = QuotaClient::new(
            url,
            QuotaAuth::AdminToken {
                user: "test@example.com".into(),
                token: "test-token".into(),
            },
            Duration::from_secs(5),
            Duration::from_secs(3600),
        )
        .unwrap();
        QuotaCache::new(Arc::new(client), 1024)
    }

    #[tokio::test]
    async fn short_max_age_deny_expires_on_time() {
        let (url, counter) = sequence_server(vec![
            (
                AxumStatus::PAYMENT_REQUIRED,
                "max-age=1, private",
                r#"{"block_reason":"orbit_user_deactivated"}"#,
            ),
            (AxumStatus::OK, "max-age=60, private", ""),
        ])
        .await;
        let cache = cache_for(url);

        assert_eq!(
            cache.check(request_with("1")).await,
            (
                QuotaGateDecision::Deny(Some("orbit_user_deactivated".into())),
                CacheOutcome::Miss
            )
        );
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(
            cache.check(request_with("1")).await,
            (QuotaGateDecision::Allow, CacheOutcome::Miss)
        );
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn no_store_and_zero_max_age_decisions_are_not_reused() {
        for cache_control in ["no-store", "max-age=0, private"] {
            let (url, counter) = sequence_server(vec![(
                AxumStatus::PAYMENT_REQUIRED,
                cache_control,
                r#"{"block_reason":"orbit_user_limit_reached"}"#,
            )])
            .await;
            let cache = cache_for(url);
            for _ in 0..3 {
                assert_eq!(cache.check(request_with("1")).await.1, CacheOutcome::Miss);
            }
            assert_eq!(counter.load(Ordering::SeqCst), 3, "{cache_control}");
        }
    }

    #[tokio::test]
    async fn decisions_are_cached_per_user_and_namespace() {
        let (url, counter) = sequence_server(vec![
            (
                AxumStatus::PAYMENT_REQUIRED,
                "max-age=300, private",
                r#"{"block_reason":"orbit_user_deactivated"}"#,
            ),
            (AxumStatus::OK, "max-age=300, private", ""),
        ])
        .await;
        let cache = cache_for(url);

        let denied = request_with("1");
        let mut other_user = request_with("2");
        other_user.key.root_namespace_id = denied.key.root_namespace_id.clone();
        let mut other_namespace = request_with("1");
        other_namespace.key.root_namespace_id = "other".into();

        assert!(matches!(
            cache.check(denied).await.0,
            QuotaGateDecision::Deny(_)
        ));
        assert_eq!(cache.check(other_user).await.0, QuotaGateDecision::Allow);
        assert_eq!(
            cache.check(other_namespace).await.0,
            QuotaGateDecision::Allow
        );
        assert!(matches!(
            cache.check(request_with("1")).await,
            (QuotaGateDecision::Deny(_), CacheOutcome::Hit)
        ));
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn jitter_never_zero_for_positive_input() {
        for _ in 0..100 {
            assert!(jittered(Duration::from_secs(1)) > Duration::from_millis(0));
        }
    }

    #[tokio::test]
    async fn caches_allow_decisions() {
        let (url, counter) = counting_status_server(AxumStatus::OK).await;
        let client = Arc::new(
            QuotaClient::new(
                url,
                QuotaAuth::AdminToken {
                    user: "test@example.com".into(),
                    token: "test-token".into(),
                },
                Duration::from_secs(5),
                Duration::from_secs(3600),
            )
            .unwrap(),
        );
        let cache = QuotaCache::new(client, 1024);

        for _ in 0..3 {
            assert_eq!(
                cache.check(request_with("1")).await.0,
                QuotaGateDecision::Allow
            );
        }

        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn caches_deny_decisions() {
        let (url, counter) = counting_status_server(AxumStatus::PAYMENT_REQUIRED).await;
        let client = Arc::new(
            QuotaClient::new(
                url,
                QuotaAuth::AdminToken {
                    user: "test@example.com".into(),
                    token: "test-token".into(),
                },
                Duration::from_secs(5),
                Duration::from_secs(3600),
            )
            .unwrap(),
        );
        let cache = QuotaCache::new(client, 1024);

        for _ in 0..3 {
            assert_eq!(
                cache.check(request_with("denied")).await.0,
                QuotaGateDecision::Deny(None)
            );
        }

        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cached_deny_keeps_block_reason() {
        install_crypto();
        let counter = Arc::new(AtomicUsize::new(0));
        let c = counter.clone();
        let app = Router::new().route(
            crate::constants::CDOT_QUOTA_PATH,
            get(move || {
                let c = c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    (
                        AxumStatus::PAYMENT_REQUIRED,
                        r#"{"block_reason":"license_revoked"}"#,
                    )
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = Arc::new(
            QuotaClient::new(
                format!("http://{addr}"),
                QuotaAuth::AdminToken {
                    user: "test@example.com".into(),
                    token: "test-token".into(),
                },
                Duration::from_secs(5),
                Duration::from_secs(3600),
            )
            .unwrap(),
        );
        let cache = QuotaCache::new(client, 1024);

        let expected = QuotaGateDecision::Deny(Some("license_revoked".into()));
        assert_eq!(
            cache.check(request_with("revoked")).await,
            (expected.clone(), CacheOutcome::Miss)
        );
        assert_eq!(
            cache.check(request_with("revoked")).await,
            (expected, CacheOutcome::Hit)
        );
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn coalesces_concurrent_misses_for_same_key() {
        let (url, counter) = counting_status_server(AxumStatus::OK).await;
        let client = Arc::new(
            QuotaClient::new(
                url,
                QuotaAuth::AdminToken {
                    user: "test@example.com".into(),
                    token: "test-token".into(),
                },
                Duration::from_secs(5),
                Duration::from_secs(3600),
            )
            .unwrap(),
        );
        let cache = Arc::new(QuotaCache::new(client, 1024));

        let mut handles = Vec::new();
        for _ in 0..20 {
            let c = cache.clone();
            handles.push(tokio::spawn(async move {
                c.check(request_with("concurrent")).await
            }));
        }
        for h in handles {
            assert_eq!(h.await.unwrap().0, QuotaGateDecision::Allow);
        }

        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn requests_differing_only_by_correlation_id_share_a_cache_entry() {
        let (url, counter) = counting_status_server(AxumStatus::OK).await;
        let client = Arc::new(
            QuotaClient::new(
                url,
                QuotaAuth::AdminToken {
                    user: "test@example.com".into(),
                    token: "test-token".into(),
                },
                Duration::from_secs(5),
                Duration::from_secs(3600),
            )
            .unwrap(),
        );
        let cache = QuotaCache::new(client, 1024);

        for id in ["req-a", "req-b"] {
            let mut request = request_with("correlated");
            request.correlation_id = id.into();
            assert_eq!(cache.check(request).await.0, QuotaGateDecision::Allow);
        }

        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}
