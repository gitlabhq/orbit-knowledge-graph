mod cache;
mod client;
pub mod inputs;
mod key;
mod metrics;

use std::sync::Arc;
use std::time::Duration;

use orbit_log_fields::{debug, info, warn};
use orbit_server_config::{BillingConfig, QuotaAuthMode};
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

use crate::constants::{QUOTA_MAX_CACHE_ENTRIES, REALM_SAAS, normalize_realm};
use cache::{CacheOutcome, QuotaCache, QuotaGateDecision};
use client::{FailureReason, QuotaAuth, QuotaClient};
pub use inputs::QuotaCheckInputs;
use key::CdotRequest;

const ERROR_DOMAIN: &str = "BILLING";
const REASON_GITLAB_CREDITS_EXHAUSTED: &str = "GITLAB_CREDITS_EXHAUSTED";
const CREDITS_EXHAUSTED_MESSAGE: &str = "GitLab credits exhausted";
const CHECK_FAILED_MESSAGE: &str = "Unable to verify GitLab credits";
const BLOCK_REASON_METADATA_KEY: &str = "block_reason";
const BLOCK_REASON_ORBIT_USER_DEACTIVATED: &str = "orbit_user_deactivated";
const BLOCK_REASON_ORBIT_USER_LIMIT_REACHED: &str = "orbit_user_limit_reached";
const BLOCK_REASON_ORBIT_SEAT_LIMIT_REACHED: &str = "orbit_seat_limit_reached";
const ORBIT_USER_DEACTIVATED_MESSAGE: &str =
    "GitLab Orbit is turned off for your account. Contact your administrator.";
const ORBIT_USER_LIMIT_REACHED_MESSAGE: &str =
    "You reached your monthly GitLab Orbit limit. Contact your administrator.";
const ORBIT_SEAT_LIMIT_REACHED_MESSAGE: &str =
    "No GitLab Orbit seats are available. Ask your administrator.";

pub use metrics::register as register_metrics;

#[cfg(test)]
pub(crate) static DECISION_RECORD_HITS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

pub struct QuotaService {
    inner: Option<QuotaServiceInner>,
}

struct QuotaServiceInner {
    cache: QuotaCache,
    auth_mode: QuotaAuthMode,
}

impl QuotaServiceInner {
    // Self-managed operators control egress to CustomersDot, so only GitLab.com fails open.
    fn fails_open(&self, reason: FailureReason) -> bool {
        self.auth_mode == QuotaAuthMode::AdminToken && reason.is_brief_outage()
    }
}

impl QuotaService {
    pub fn from_config(billing: &BillingConfig) -> Result<Self, reqwest::Error> {
        if !billing.quota.enabled {
            return Ok(Self { inner: None });
        }

        let cfg = &billing.quota;

        let auth = match cfg.auth_mode {
            QuotaAuthMode::AdminToken => {
                let (Some(user), Some(token)) = (cfg.api_user.clone(), cfg.api_token.clone())
                else {
                    warn!(
                        "quota.enabled=true but api_user or api_token is not set; quota gate disabled"
                    );
                    return Ok(Self { inner: None });
                };
                QuotaAuth::AdminToken { user, token }
            }
            QuotaAuthMode::LicenseChecksum => QuotaAuth::LicenseChecksum,
        };

        let client = QuotaClient::new(
            cfg.customers_dot_url.clone(),
            auth,
            Duration::from_millis(cfg.request_timeout_ms),
            Duration::from_secs(cfg.fallback_cache_ttl_secs),
        )?;
        let cache = QuotaCache::new(Arc::new(client), QUOTA_MAX_CACHE_ENTRIES);

        Ok(Self {
            inner: Some(QuotaServiceInner {
                cache,
                auth_mode: cfg.auth_mode,
            }),
        })
    }

    pub fn disabled() -> Self {
        Self { inner: None }
    }

    pub async fn check(&self, inputs: &QuotaCheckInputs) -> Result<(), Status> {
        let Some(inner) = &self.inner else {
            return Ok(());
        };

        let correlation_id = labkit::correlation::current()
            .as_ref()
            .map(|id| id.as_str().to_string())
            .unwrap_or_default();
        let realm = inputs.realm.as_deref().and_then(normalize_realm);

        if inputs.is_gitlab_team_member && realm == Some(REALM_SAAS) {
            info!(
                safe(GL_USER_ID) = inputs.user_id,
                safe(REALM) = realm,
                safe(GL_GOVERNING_NAMESPACE_ID) = inputs.root_namespace_id,
                expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "quota gate decision: skipped (GitLab team member on SaaS)"
            );
            record_skipped(&inputs.source_type);
            return Ok(());
        }

        if inputs.orbit_quota_exempt && realm == Some(REALM_SAAS) {
            info!(
                safe(GL_USER_ID) = inputs.user_id,
                safe(REALM) = realm,
                safe(GL_GOVERNING_NAMESPACE_ID) = inputs.root_namespace_id,
                expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "quota gate decision: skipped (Orbit quota exempt namespace on SaaS)"
            );
            record_skipped(&inputs.source_type);
            return Ok(());
        }

        if inner.auth_mode == QuotaAuthMode::LicenseChecksum && inputs.license_checksum.is_none() {
            debug!(
                safe(GL_USER_ID) = inputs.user_id,
                safe(REALM) = realm,
                safe(INSTANCE_ID) = inputs.instance_id.as_deref(),
                safe(UNIQUE_INSTANCE_ID) = inputs.unique_instance_id.as_deref(),
                safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "quota gate decision: skipped (no license_checksum claim)"
            );
            record_skipped(&inputs.source_type);
            return Ok(());
        }

        // Temporary until Rails rejects SaaS requests without a governing namespace.
        // CustomersDot can't resolve them, so they are neither checked nor billed.
        if inputs.root_namespace_id.is_none()
            && inputs.realm.as_deref().and_then(normalize_realm) == Some(REALM_SAAS)
        {
            warn!(
                safe(GL_USER_ID) = inputs.user_id,
                safe(REALM) = realm,
                expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "quota gate decision: skipped (no root_namespace_id claim on SaaS)"
            );
            record_skipped(&inputs.source_type);
            return Ok(());
        }

        let Some(request) = CdotRequest::from_inputs(inputs, &correlation_id) else {
            warn!(
                safe(GL_USER_ID) = inputs.user_id,
                safe(REALM) = realm,
                safe(GL_GOVERNING_NAMESPACE_ID) = inputs.root_namespace_id,
                expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                safe(INSTANCE_ID) = inputs.instance_id.as_deref(),
                safe(UNIQUE_INSTANCE_ID) = inputs.unique_instance_id.as_deref(),
                safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "quota check failed: required claim fields missing"
            );
            return Err(Status::internal(
                "quota check failed: required fields missing from token claims",
            ));
        };

        let (gate_decision, cache_outcome) = inner.cache.check(request).await;
        let fail_open = matches!(
            gate_decision,
            QuotaGateDecision::Failed(reason, _) if inner.fails_open(reason)
        );
        record_decision(
            &gate_decision,
            fail_open,
            cache_outcome,
            &inputs.source_type,
        );

        match gate_decision {
            QuotaGateDecision::Allow => {
                info!(
                    safe(GL_USER_ID) = inputs.user_id,
                    safe(REALM) = realm,
                    safe(GL_GOVERNING_NAMESPACE_ID) = inputs.root_namespace_id,
                    expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                    safe(INSTANCE_ID) = inputs.instance_id.as_deref(),
                    safe(UNIQUE_INSTANCE_ID) = inputs.unique_instance_id.as_deref(),
                    safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                    safe(CACHE_HIT) = matches!(cache_outcome, CacheOutcome::Hit),
                    safe(CORRELATION_ID) = correlation_id.as_str(),
                    "quota gate decision: allow"
                );
                Ok(())
            }
            QuotaGateDecision::Failed(reason, _) if fail_open => {
                warn!(
                    safe(GL_USER_ID) = inputs.user_id,
                    safe(REALM) = realm,
                    safe(GL_GOVERNING_NAMESPACE_ID) = inputs.root_namespace_id,
                    expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                    safe(INSTANCE_ID) = inputs.instance_id.as_deref(),
                    safe(UNIQUE_INSTANCE_ID) = inputs.unique_instance_id.as_deref(),
                    safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                    safe(REASON) = <&str>::from(reason),
                    safe(CORRELATION_ID) = correlation_id.as_str(),
                    "quota gate decision: fail_open"
                );
                Ok(())
            }
            QuotaGateDecision::Failed(reason, block_reason) => {
                warn!(
                    safe(GL_USER_ID) = inputs.user_id,
                    safe(REALM) = realm,
                    safe(GL_GOVERNING_NAMESPACE_ID) = inputs.root_namespace_id,
                    expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                    safe(INSTANCE_ID) = inputs.instance_id.as_deref(),
                    safe(UNIQUE_INSTANCE_ID) = inputs.unique_instance_id.as_deref(),
                    safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                    safe(REASON) = <&str>::from(reason),
                    expanded(BLOCK_REASON) = block_reason.as_deref().unwrap_or("none"),
                    safe(CACHE_HIT) = matches!(cache_outcome, CacheOutcome::Hit),
                    safe(CORRELATION_ID) = correlation_id.as_str(),
                    "quota gate decision: fail_closed"
                );
                Err(credits_exhausted_status(CHECK_FAILED_MESSAGE))
            }
            QuotaGateDecision::Deny(block_reason) => {
                info!(
                    safe(GL_USER_ID) = inputs.user_id,
                    safe(REALM) = realm,
                    safe(GL_GOVERNING_NAMESPACE_ID) = inputs.root_namespace_id,
                    expanded(GLOBAL_USER_ID) = inputs.global_user_id.as_deref(),
                    safe(INSTANCE_ID) = inputs.instance_id.as_deref(),
                    safe(UNIQUE_INSTANCE_ID) = inputs.unique_instance_id.as_deref(),
                    safe(SOURCE_TYPE) = inputs.source_type.as_str(),
                    expanded(BLOCK_REASON) = block_reason.as_deref().unwrap_or("none"),
                    safe(CACHE_HIT) = matches!(cache_outcome, CacheOutcome::Hit),
                    safe(CORRELATION_ID) = correlation_id.as_str(),
                    "quota gate decision: denied"
                );
                Err(denied_status(block_reason.as_deref()))
            }
        }
    }
}

fn denied_status(block_reason: Option<&str>) -> Status {
    let (message, known_reason) = match block_reason {
        Some(BLOCK_REASON_ORBIT_USER_DEACTIVATED) => (
            ORBIT_USER_DEACTIVATED_MESSAGE,
            Some(BLOCK_REASON_ORBIT_USER_DEACTIVATED),
        ),
        Some(BLOCK_REASON_ORBIT_USER_LIMIT_REACHED) => (
            ORBIT_USER_LIMIT_REACHED_MESSAGE,
            Some(BLOCK_REASON_ORBIT_USER_LIMIT_REACHED),
        ),
        Some(BLOCK_REASON_ORBIT_SEAT_LIMIT_REACHED) => (
            ORBIT_SEAT_LIMIT_REACHED_MESSAGE,
            Some(BLOCK_REASON_ORBIT_SEAT_LIMIT_REACHED),
        ),
        _ => (CREDITS_EXHAUSTED_MESSAGE, None),
    };
    let metadata = known_reason
        .map(|reason| (BLOCK_REASON_METADATA_KEY.to_string(), reason.to_string()))
        .into_iter()
        .collect();
    error_info_status(message, metadata)
}

fn credits_exhausted_status(message: &str) -> Status {
    error_info_status(message, std::collections::HashMap::new())
}

fn error_info_status(message: &str, metadata: std::collections::HashMap<String, String>) -> Status {
    let details =
        ErrorDetails::with_error_info(REASON_GITLAB_CREDITS_EXHAUSTED, ERROR_DOMAIN, metadata);
    Status::with_error_details(Code::ResourceExhausted, message, details)
}

fn record_skipped(source_type: &str) {
    use orbit_observability::billing::quota::values::{MISS, SKIPPED};
    record(SKIPPED, MISS, source_type);
}

fn record_decision(
    gate: &QuotaGateDecision,
    fail_open: bool,
    cache: CacheOutcome,
    source_type: &str,
) {
    use orbit_observability::billing::quota::values::{
        ALLOW, DENY, FAIL_CLOSED, FAIL_OPEN, HIT, MISS,
    };

    let decision_label = match gate {
        QuotaGateDecision::Allow => ALLOW,
        QuotaGateDecision::Deny(_) => DENY,
        QuotaGateDecision::Failed(..) if fail_open => FAIL_OPEN,
        QuotaGateDecision::Failed(..) => FAIL_CLOSED,
    };
    let cache_label = match cache {
        CacheOutcome::Hit => HIT,
        CacheOutcome::Miss => MISS,
    };
    record(decision_label, cache_label, source_type);
}

fn record(decision_label: &'static str, cache_label: &'static str, source_type: &str) {
    use orbit_observability::billing::quota::labels::{
        CACHE as CACHE_LABEL, DECISION, SOURCE_TYPE,
    };

    metrics::QUOTA_METRICS.decisions.add(
        1,
        &[
            opentelemetry::KeyValue::new(DECISION, decision_label),
            opentelemetry::KeyValue::new(CACHE_LABEL, cache_label),
            opentelemetry::KeyValue::new(SOURCE_TYPE, metered_source_type_label(source_type)),
        ],
    );
    #[cfg(test)]
    DECISION_RECORD_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

fn metered_source_type_label(s: &str) -> &'static str {
    match s {
        "mcp" => "mcp",
        "rest" => "rest",
        "frontend" => "frontend",
        "core" => "core",
        "dws" => "dws",
        "code_intelligence" => "code_intelligence",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::StatusCode as AxumStatus;
    use axum::routing::get;
    use orbit_server_config::{AppConfig, QuotaConfig};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    fn install_crypto() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }

    fn inputs_with_source(source_type: &str) -> QuotaCheckInputs {
        QuotaCheckInputs {
            source_type: source_type.into(),
            user_id: 1,
            realm: Some("SaaS".into()),
            global_user_id: Some("g".into()),
            root_namespace_id: Some(1),
            instance_id: None,
            unique_instance_id: Some("u".into()),
            instance_version: Some("19.5.0".into()),
            license_checksum: None,
            is_gitlab_team_member: false,
            orbit_quota_exempt: false,
        }
    }

    const CHECKSUM: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn license_inputs(source_type: &str) -> QuotaCheckInputs {
        QuotaCheckInputs {
            realm: Some("self-managed".into()),
            root_namespace_id: None,
            instance_id: Some("i".into()),
            license_checksum: Some(CHECKSUM.into()),
            ..inputs_with_source(source_type)
        }
    }

    fn license_service_for(url: String) -> QuotaService {
        let mut cfg = enabled_billing(url);
        cfg.quota.auth_mode = QuotaAuthMode::LicenseChecksum;
        cfg.quota.api_user = None;
        cfg.quota.api_token = None;
        QuotaService::from_config(&cfg).unwrap()
    }

    async fn counting_server(status: AxumStatus) -> (String, Arc<AtomicUsize>) {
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

    fn enabled_billing(customers_dot_url: String) -> BillingConfig {
        BillingConfig {
            enabled: true,
            collector_url: String::new(),
            auth_mode: Default::default(),
            quota: QuotaConfig {
                enabled: true,
                customers_dot_url,
                auth_mode: QuotaAuthMode::AdminToken,
                api_user: Some("test@example.com".into()),
                api_token: Some("test-token".into()),
                request_timeout_ms: 5_000,
                fallback_cache_ttl_secs: 3_600,
            },
        }
    }

    fn service_for(url: String) -> QuotaService {
        QuotaService::from_config(&enabled_billing(url)).unwrap()
    }

    #[tokio::test]
    async fn disabled_service_allows_any_inputs() {
        let svc = QuotaService::disabled();
        assert!(svc.check(&inputs_with_source("mcp")).await.is_ok());
    }

    #[tokio::test]
    async fn from_config_independent_of_billing_flag() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let cfg = BillingConfig {
            enabled: false,
            collector_url: String::new(),
            auth_mode: Default::default(),
            quota: QuotaConfig {
                enabled: true,
                customers_dot_url: url,
                auth_mode: QuotaAuthMode::AdminToken,
                api_user: Some("test@example.com".into()),
                api_token: Some("test-token".into()),
                request_timeout_ms: 5_000,
                fallback_cache_ttl_secs: 3_600,
            },
        };
        let svc = QuotaService::from_config(&cfg).unwrap();

        let err = svc.check(&inputs_with_source("mcp")).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn from_config_disabled_when_quota_off() {
        let cfg = BillingConfig {
            enabled: true,
            collector_url: String::new(),
            auth_mode: Default::default(),
            quota: QuotaConfig {
                enabled: false,
                ..AppConfig::embedded_defaults().billing.quota
            },
        };
        let svc = QuotaService::from_config(&cfg).unwrap();
        assert!(svc.check(&inputs_with_source("mcp")).await.is_ok());
    }

    #[tokio::test]
    async fn from_config_disabled_when_api_credentials_missing() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let cfg = BillingConfig {
            enabled: true,
            collector_url: String::new(),
            auth_mode: Default::default(),
            quota: QuotaConfig {
                enabled: true,
                customers_dot_url: url,
                auth_mode: QuotaAuthMode::AdminToken,
                api_user: None,
                api_token: None,
                request_timeout_ms: 5_000,
                fallback_cache_ttl_secs: 3_600,
            },
        };
        let svc = QuotaService::from_config(&cfg).unwrap();

        assert!(svc.check(&inputs_with_source("mcp")).await.is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn mcp_denies_on_payment_required() {
        let (url, _counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = service_for(url);
        let before = DECISION_RECORD_HITS.load(Ordering::Relaxed);
        let err = svc.check(&inputs_with_source("mcp")).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        let error_info = err
            .get_error_details()
            .error_info()
            .cloned()
            .expect("deny status must carry an ErrorInfo detail");
        assert_eq!(error_info.reason, REASON_GITLAB_CREDITS_EXHAUSTED);
        assert_eq!(error_info.domain, ERROR_DOMAIN);
        assert_eq!(err.message(), CREDITS_EXHAUSTED_MESSAGE);
        let after = DECISION_RECORD_HITS.load(Ordering::Relaxed);
        assert!(
            after > before,
            "record_decision must fire on deny (before={before}, after={after})"
        );
    }

    #[tokio::test]
    async fn rest_denies_on_payment_required() {
        let (url, _counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = service_for(url);
        let before = DECISION_RECORD_HITS.load(Ordering::Relaxed);
        let err = svc.check(&inputs_with_source("rest")).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        let after = DECISION_RECORD_HITS.load(Ordering::Relaxed);
        assert!(
            after > before,
            "record_decision must fire on deny (before={before}, after={after})"
        );
    }

    async fn blocking_server(body: &'static str) -> (String, Arc<AtomicUsize>) {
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
                        [
                            ("content-type", "application/json"),
                            ("cache-control", "max-age=300, private"),
                        ],
                        body,
                    )
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), counter)
    }

    fn deny_details(err: &Status) -> tonic_types::ErrorInfo {
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        let info = err
            .get_error_details()
            .error_info()
            .cloned()
            .expect("deny status must carry an ErrorInfo detail");
        assert_eq!(info.reason, REASON_GITLAB_CREDITS_EXHAUSTED);
        assert_eq!(info.domain, ERROR_DOMAIN);
        info
    }

    #[tokio::test]
    async fn deactivated_user_gets_turned_off_message() {
        let (url, _counter) = blocking_server(r#"{"block_reason":"orbit_user_deactivated"}"#).await;
        let err = service_for(url)
            .check(&inputs_with_source("mcp"))
            .await
            .unwrap_err();
        let info = deny_details(&err);
        assert_eq!(err.message(), ORBIT_USER_DEACTIVATED_MESSAGE);
        assert_eq!(
            info.metadata
                .get(BLOCK_REASON_METADATA_KEY)
                .map(String::as_str),
            Some(BLOCK_REASON_ORBIT_USER_DEACTIVATED)
        );
    }

    #[tokio::test]
    async fn user_over_limit_gets_limit_reached_message() {
        let (url, _counter) =
            blocking_server(r#"{"block_reason":"orbit_user_limit_reached"}"#).await;
        let err = service_for(url)
            .check(&inputs_with_source("rest"))
            .await
            .unwrap_err();
        let info = deny_details(&err);
        assert_eq!(err.message(), ORBIT_USER_LIMIT_REACHED_MESSAGE);
        assert_eq!(
            info.metadata
                .get(BLOCK_REASON_METADATA_KEY)
                .map(String::as_str),
            Some(BLOCK_REASON_ORBIT_USER_LIMIT_REACHED)
        );
    }

    #[tokio::test]
    async fn new_user_past_the_seat_cap_gets_seat_limit_message() {
        let (url, _counter) =
            blocking_server(r#"{"block_reason":"orbit_seat_limit_reached"}"#).await;
        let err = service_for(url)
            .check(&inputs_with_source("rest"))
            .await
            .unwrap_err();
        let info = deny_details(&err);
        assert_eq!(err.message(), ORBIT_SEAT_LIMIT_REACHED_MESSAGE);
        assert_eq!(
            info.metadata
                .get(BLOCK_REASON_METADATA_KEY)
                .map(String::as_str),
            Some(BLOCK_REASON_ORBIT_SEAT_LIMIT_REACHED)
        );
    }

    #[tokio::test]
    async fn other_block_reasons_keep_credits_exhausted_message() {
        for body in [
            r#"{"block_reason":"usage_not_allowed"}"#,
            r#"{"block_reason":"Orbit_User_Deactivated"}"#,
            r#"{"block_reason":""}"#,
            r#"{}"#,
            "not json",
        ] {
            let (url, _counter) = blocking_server(body).await;
            let err = service_for(url)
                .check(&inputs_with_source("mcp"))
                .await
                .unwrap_err();
            let info = deny_details(&err);
            assert_eq!(err.message(), CREDITS_EXHAUSTED_MESSAGE, "body {body}");
            assert!(info.metadata.is_empty(), "body {body}");
        }
    }

    #[tokio::test]
    async fn cached_deny_keeps_its_reason() {
        let (url, counter) = blocking_server(r#"{"block_reason":"orbit_user_deactivated"}"#).await;
        let svc = service_for(url);
        for _ in 0..3 {
            let err = svc.check(&inputs_with_source("mcp")).await.unwrap_err();
            assert_eq!(err.message(), ORBIT_USER_DEACTIVATED_MESSAGE);
        }
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn mcp_allowed_on_ok() {
        let (url, _counter) = counting_server(AxumStatus::OK).await;
        let svc = service_for(url);
        let before = DECISION_RECORD_HITS.load(Ordering::Relaxed);
        assert!(svc.check(&inputs_with_source("mcp")).await.is_ok());
        let after = DECISION_RECORD_HITS.load(Ordering::Relaxed);
        assert!(
            after > before,
            "record_decision must fire on allow (before={before}, after={after})"
        );
    }

    #[tokio::test]
    async fn errors_when_realm_missing() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = service_for(url);
        let mut inputs = inputs_with_source("mcp");
        inputs.realm = None;

        let err = svc.check(&inputs).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Internal);
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn skips_when_saas_root_namespace_id_missing() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = service_for(url);
        for realm in ["SaaS", "saas"] {
            let inputs = QuotaCheckInputs {
                realm: Some(realm.into()),
                root_namespace_id: None,
                ..inputs_with_source("mcp")
            };
            assert!(svc.check(&inputs).await.is_ok(), "{realm}");
        }
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn skips_for_gitlab_team_member_on_saas() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = service_for(url);
        let inputs = QuotaCheckInputs {
            is_gitlab_team_member: true,
            ..inputs_with_source("mcp")
        };

        assert!(svc.check(&inputs).await.is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn skips_for_orbit_quota_exempt_on_saas() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = service_for(url);
        let inputs = QuotaCheckInputs {
            orbit_quota_exempt: true,
            ..inputs_with_source("mcp")
        };

        assert!(svc.check(&inputs).await.is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn checks_orbit_quota_exempt_off_saas() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = license_service_for(url);
        let inputs = QuotaCheckInputs {
            orbit_quota_exempt: true,
            ..license_inputs("mcp")
        };

        let err = svc.check(&inputs).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn checks_gitlab_team_member_off_saas() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = license_service_for(url);
        let inputs = QuotaCheckInputs {
            is_gitlab_team_member: true,
            ..license_inputs("mcp")
        };

        let err = svc.check(&inputs).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fails_closed_uncached_on_unexpected_statuses() {
        for status in [
            AxumStatus::NO_CONTENT,
            AxumStatus::TEMPORARY_REDIRECT,
            AxumStatus::UNAUTHORIZED,
            AxumStatus::FORBIDDEN,
            AxumStatus::UNPROCESSABLE_ENTITY,
            AxumStatus::INTERNAL_SERVER_ERROR,
            AxumStatus::NOT_IMPLEMENTED,
        ] {
            let (url, counter) = counting_server(status).await;
            let svc = service_for(url);
            let before = DECISION_RECORD_HITS.load(Ordering::Relaxed);

            for _ in 0..2 {
                let err = svc.check(&inputs_with_source("mcp")).await.unwrap_err();
                assert_eq!(err.code(), tonic::Code::ResourceExhausted, "{status}");
                let error_info = err
                    .get_error_details()
                    .error_info()
                    .cloned()
                    .expect("fail-closed status must carry an ErrorInfo detail");
                assert_eq!(error_info.reason, REASON_GITLAB_CREDITS_EXHAUSTED);
                assert_eq!(err.message(), CHECK_FAILED_MESSAGE);
            }
            assert_eq!(counter.load(Ordering::SeqCst), 2, "{status}");
            let after = DECISION_RECORD_HITS.load(Ordering::Relaxed);
            assert!(
                after > before,
                "record_decision must fire on fail-closed (before={before}, after={after})"
            );
        }
    }

    #[tokio::test]
    async fn fails_open_uncached_on_server_errors() {
        for status in [
            AxumStatus::BAD_GATEWAY,
            AxumStatus::SERVICE_UNAVAILABLE,
            AxumStatus::GATEWAY_TIMEOUT,
        ] {
            let (url, counter) = counting_server(status).await;
            let svc = service_for(url);

            for _ in 0..2 {
                assert!(
                    svc.check(&inputs_with_source("mcp")).await.is_ok(),
                    "{status}"
                );
            }
            assert_eq!(counter.load(Ordering::SeqCst), 4, "{status}");
        }
    }

    #[tokio::test]
    async fn fails_open_when_cdot_unreachable() {
        install_crypto();
        let svc = service_for("http://127.0.0.1:1".into());
        assert!(svc.check(&inputs_with_source("mcp")).await.is_ok());
    }

    #[tokio::test]
    async fn license_mode_fails_closed_when_cdot_is_down() {
        let (url, _) = counting_server(AxumStatus::SERVICE_UNAVAILABLE).await;
        let svc = license_service_for(url);
        let err = svc.check(&license_inputs("mcp")).await.unwrap_err();
        assert_eq!(err.message(), CHECK_FAILED_MESSAGE);

        install_crypto();
        let svc = license_service_for("http://127.0.0.1:1".into());
        let err = svc.check(&license_inputs("mcp")).await.unwrap_err();
        assert_eq!(err.message(), CHECK_FAILED_MESSAGE);
    }

    #[tokio::test]
    async fn open_circuit_keeps_cached_deny() {
        install_crypto();
        let app = Router::new().route(
            crate::constants::CDOT_QUOTA_PATH,
            get(|uri: axum::http::Uri| async move {
                let denied_user = uri
                    .query()
                    .unwrap_or_default()
                    .split('&')
                    .any(|p| p == "user_id=1");
                if denied_user {
                    AxumStatus::PAYMENT_REQUIRED
                } else {
                    AxumStatus::BAD_GATEWAY
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let svc = service_for(format!("http://{addr}"));
        let denied = inputs_with_source("mcp");
        let other = QuotaCheckInputs {
            user_id: 2,
            ..inputs_with_source("mcp")
        };

        let err = svc.check(&denied).await.unwrap_err();
        assert_eq!(err.message(), CREDITS_EXHAUSTED_MESSAGE);
        for _ in 0..3 {
            assert!(svc.check(&other).await.is_ok());
        }
        let err = svc.check(&denied).await.unwrap_err();
        assert_eq!(err.message(), CREDITS_EXHAUSTED_MESSAGE);
    }

    #[tokio::test]
    async fn license_mode_enables_gate_without_admin_credentials() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = license_service_for(url);

        for _ in 0..2 {
            let err = svc.check(&license_inputs("mcp")).await.unwrap_err();
            assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        }
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn license_mode_caches_allow() {
        let (url, counter) = counting_server(AxumStatus::OK).await;
        let svc = license_service_for(url);

        assert!(svc.check(&license_inputs("rest")).await.is_ok());
        assert!(svc.check(&license_inputs("rest")).await.is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn license_mode_401_fails_closed_uncached() {
        let (url, counter) = counting_server(AxumStatus::UNAUTHORIZED).await;
        let svc = license_service_for(url);

        for _ in 0..2 {
            let err = svc.check(&license_inputs("mcp")).await.unwrap_err();
            assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        }
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn license_mode_without_checksum_allows_without_calling_cdot() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = license_service_for(url);
        let inputs = QuotaCheckInputs {
            license_checksum: None,
            ..license_inputs("mcp")
        };

        assert!(svc.check(&inputs).await.is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn admin_mode_ignores_license_checksum() {
        let (url, counter) = counting_server(AxumStatus::PAYMENT_REQUIRED).await;
        let svc = service_for(url);
        let inputs = QuotaCheckInputs {
            license_checksum: Some(CHECKSUM.into()),
            ..inputs_with_source("mcp")
        };

        let err = svc.check(&inputs).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}
