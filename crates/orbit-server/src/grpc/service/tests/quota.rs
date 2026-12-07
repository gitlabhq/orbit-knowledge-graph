use std::sync::Mutex;

use axum::Router;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::routing::get;
use orbit_server_config::{AppConfig, QuotaAuthMode};
use tokio::net::TcpListener;

use super::*;

const CHECKSUM: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

type Recorded = Arc<Mutex<Vec<(HeaderMap, String)>>>;

async fn customers_dot_denying_every_request() -> (String, Recorded) {
    let recorded: Recorded = Arc::default();
    let recorder = recorded.clone();
    let app = Router::new().route(
        "/api/v1/consumers/resolve",
        get(move |headers: HeaderMap, uri: Uri| {
            let recorder = recorder.clone();
            async move {
                let query = uri.query().unwrap_or_default().to_string();
                recorder.lock().unwrap().push((headers, query));
                StatusCode::PAYMENT_REQUIRED
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), recorded)
}

fn license_checksum_quota(customers_dot_url: String) -> QuotaService {
    let mut billing = AppConfig::embedded_defaults().billing;
    billing.quota.enabled = true;
    billing.quota.customers_dot_url = customers_dot_url;
    billing.quota.auth_mode = QuotaAuthMode::LicenseChecksum;
    QuotaService::from_config(&billing).unwrap()
}

fn self_managed_token_with_license_checksum() -> String {
    let now = chrono::Utc::now().timestamp();
    let mut claims = serde_json::to_value(Claims {
        iat: now,
        exp: now + 3600,
        realm: Some("self-managed".into()),
        instance_id: Some("inst-1".into()),
        unique_instance_id: Some("uniq-1".into()),
        instance_version: Some("19.5.0".into()),
        source_type: SourceType::Mcp,
        ..test_claims()
    })
    .unwrap();
    claims["license_checksum"] = CHECKSUM.into();
    encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(b"test-secret-that-is-at-least-32-bytes-long"),
    )
    .unwrap()
}

#[tokio::test]
async fn execute_query_presents_the_jwt_license_checksum_to_customers_dot() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (customers_dot_url, recorded) = customers_dot_denying_every_request().await;
    let service = test_service().with_quota(Arc::new(license_checksum_quota(customers_dot_url)));
    let mut client = serve(service).await;

    let mut request = Request::new(tokio_stream::empty::<ExecuteQueryMessage>());
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!(
            "Bearer {}",
            self_managed_token_with_license_checksum()
        ))
        .unwrap(),
    );
    let status = client.execute_query(request).await.unwrap_err();

    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    let recorded = recorded.lock().unwrap();
    let [(headers, query)] = recorded.as_slice() else {
        panic!(
            "expected exactly one CustomersDot call, got {}",
            recorded.len()
        );
    };
    assert_eq!(headers.get("x-license-token").unwrap(), CHECKSUM);
    assert!(headers.get("x-admin-token").is_none());
    for param in [
        "realm=self-managed",
        "instance_id=inst-1",
        "unique_instance_id=uniq-1",
        "instance_version=19.5.0",
        "feature_qualified_name=orbit_mcp",
    ] {
        assert!(
            query.split('&').any(|p| p == param),
            "{param} missing from {query}"
        );
    }
}

async fn customers_dot_blocking_with(body: &'static str) -> String {
    let app = Router::new().route(
        "/api/v1/consumers/resolve",
        get(move || async move {
            (
                StatusCode::PAYMENT_REQUIRED,
                [
                    ("content-type", "application/json"),
                    ("cache-control", "max-age=60, private"),
                ],
                body,
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test]
async fn execute_query_returns_the_orbit_limit_reason_to_gitlab() {
    use tonic_types::StatusExt;

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    for (body, message, block_reason) in [
        (
            r#"{"block_reason":"orbit_user_deactivated"}"#,
            "GitLab Orbit is turned off for your account. Contact your administrator.",
            Some("orbit_user_deactivated"),
        ),
        (
            r#"{"block_reason":"orbit_user_limit_reached"}"#,
            "You reached your monthly GitLab Orbit limit. Contact your administrator.",
            Some("orbit_user_limit_reached"),
        ),
        (
            r#"{"block_reason":"usage_not_allowed"}"#,
            "GitLab credits exhausted",
            None,
        ),
    ] {
        let customers_dot_url = customers_dot_blocking_with(body).await;
        let service =
            test_service().with_quota(Arc::new(license_checksum_quota(customers_dot_url)));
        let mut client = serve(service).await;

        let mut request = Request::new(tokio_stream::empty::<ExecuteQueryMessage>());
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!(
                "Bearer {}",
                self_managed_token_with_license_checksum()
            ))
            .unwrap(),
        );
        let status = client.execute_query(request).await.unwrap_err();

        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{body}");
        assert_eq!(status.message(), message, "{body}");
        let info = status
            .get_error_details()
            .error_info()
            .cloned()
            .expect("deny status must carry an ErrorInfo detail");
        assert_eq!(info.reason, "GITLAB_CREDITS_EXHAUSTED", "{body}");
        assert_eq!(info.domain, "BILLING", "{body}");
        assert_eq!(
            info.metadata.get("block_reason").map(String::as_str),
            block_reason,
            "{body}"
        );
    }
}
