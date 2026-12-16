use std::collections::HashMap;
use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use cynic::{GraphQlResponse, Operation};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::api::{Api, ErrorExtensions};
use super::error::{EXIT_GENERIC, RemoteError, map_http_error_with_retry_after};
use super::retry::{self, Policy};

const DEFAULT_GITLAB_BASE_URL: &str = "https://gitlab.com";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const READ_TIMEOUT: Duration = Duration::from_secs(120);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);
const SKILL_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

const QUERY_PATH: &str = "/api/v4/orbit/query";
const GRAPHQL_PATH: &str = "/api/graphql";
const SKILLS_PATH: &str = "/api/v4/orbit/skills";
const GREP_PATH: &str = "/api/v4/orbit/grep";
const CONTEXT_PATH: &str = "/api/v4/orbit/context";
const SHORT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const GREP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

static UNREACHABLE: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Default::default);

pub(crate) struct SkillHttpResponse {
    pub(crate) status: u16,
    pub(crate) etag: Option<String>,
    pub(crate) body: Vec<u8>,
}

#[derive(Clone)]
pub(crate) struct OrbitClient {
    endpoint: ResolvedEndpoint,
    http: reqwest::Client,
    retries_enabled: bool,
}

#[derive(Clone)]
struct ResolvedEndpoint {
    base_url: String,
    header_name: String,
    header_value: String,
}

impl OrbitClient {
    pub(crate) fn from_env() -> Result<Self, RemoteError> {
        Self::from_env_in(Path::new("."))
    }

    pub(crate) fn from_env_in(dir: &Path) -> Result<Self, RemoteError> {
        let endpoint = resolve_endpoint(
            |key| std::env::var(key).ok(),
            || resolve_via_credential_helper(dir),
        )?;
        Self::new(endpoint)
    }

    pub(crate) fn identity(&self) -> String {
        let endpoint = &self.endpoint;
        format!(
            "{}\n{}: {}",
            endpoint.base_url.trim_end_matches('/'),
            endpoint.header_name,
            endpoint.header_value
        )
    }

    pub(crate) fn from_env_in_if_signed_in(dir: &Path) -> Result<Option<Self>, RemoteError> {
        match resolve_endpoint(
            |key| std::env::var(key).ok(),
            || resolve_via_credential_helper(dir),
        ) {
            Ok(endpoint) => Self::new(endpoint).map(Some),
            Err(error) if error.is::<MissingCredential>() => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn new(endpoint: ResolvedEndpoint) -> Result<Self, RemoteError> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let http = reqwest::Client::builder()
            .user_agent(build_user_agent(|key| std::env::var(key).ok()))
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| {
                RemoteError::new(EXIT_GENERIC, format!("failed to build HTTP client: {e}"))
            })?;
        Ok(Self {
            endpoint,
            http,
            retries_enabled: true,
        })
    }

    pub(crate) fn without_retries(mut self) -> Self {
        self.retries_enabled = false;
        self
    }

    pub(crate) fn origin(&self) -> Result<String, RemoteError> {
        let origin = self.parse_base_url()?.origin().ascii_serialization();
        if origin == "null" {
            return Err(RemoteError::new(
                EXIT_GENERIC,
                "Orbit API base URL must have an HTTP(S) origin",
            ));
        }
        Ok(origin)
    }

    pub(crate) fn get_host(&self) -> Result<String, RemoteError> {
        let url = self.parse_base_url()?;
        url.host_str()
            .map(str::to_string)
            .ok_or_else(|| RemoteError::new(EXIT_GENERIC, "Orbit API base URL must have a host"))
    }

    fn parse_base_url(&self) -> Result<reqwest::Url, RemoteError> {
        reqwest::Url::parse(&self.endpoint.base_url).map_err(|error| {
            RemoteError::new(EXIT_GENERIC, format!("invalid Orbit API base URL: {error}"))
        })
    }

    pub(crate) async fn list_skills(&self) -> Result<SkillHttpResponse, RemoteError> {
        self.skill_response(self.http.get(self.url(SKILLS_PATH)))
            .await
    }

    pub(crate) async fn get_skill(
        &self,
        name: &str,
        etag: Option<&str>,
    ) -> Result<SkillHttpResponse, RemoteError> {
        let mut request = self.http.get(self.url(&format!("{SKILLS_PATH}/{name}")));
        if let Some(etag) = etag {
            request = request.header(reqwest::header::IF_NONE_MATCH, etag);
        }
        self.skill_response(request).await
    }

    async fn skill_response(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<SkillHttpResponse, RemoteError> {
        let response = self
            .send_authenticated(request.timeout(SKILL_REQUEST_TIMEOUT))
            .await?;
        let status = response.status().as_u16();
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let body = read_body(response).await?;
        Ok(SkillHttpResponse { status, etag, body })
    }

    pub(crate) async fn get_grep(&self, params: &[(&str, String)]) -> Result<Vec<u8>, RemoteError> {
        let response = self
            .send(
                self.http
                    .get(self.url(GREP_PATH))
                    .query(params)
                    .timeout(GREP_REQUEST_TIMEOUT),
                Policy::BEST_EFFORT,
            )
            .await?;
        read_body(response).await
    }

    pub(crate) async fn post_context(&self, body: Vec<u8>) -> Result<Vec<u8>, RemoteError> {
        self.post_json(CONTEXT_PATH, body, Policy::QUERY).await
    }

    pub(crate) async fn query_raw(&self, body: Vec<u8>) -> Result<Vec<u8>, RemoteError> {
        self.post_json(QUERY_PATH, body, Policy::QUERY).await
    }

    pub(crate) async fn query_raw_with_headers(
        &self,
        body: Vec<u8>,
        extra_headers: &[(&str, &str)],
    ) -> Result<Vec<u8>, RemoteError> {
        self.post_json_with_headers(QUERY_PATH, body, extra_headers, Policy::QUERY)
            .await
    }

    pub(crate) async fn query_named(
        &self,
        name: &str,
        body: Vec<u8>,
        extra_headers: &[(&str, &str)],
    ) -> Result<Vec<u8>, RemoteError> {
        self.post_json_with_headers(
            &format!("{QUERY_PATH}/{name}"),
            body,
            extra_headers,
            Policy::QUERY,
        )
        .await
    }

    pub(crate) async fn grep_query(&self, body: Vec<u8>) -> Result<(u16, Vec<u8>), RemoteError> {
        self.ensure_reachable()?;
        let response = self
            .send_raw(
                self.http
                    .post(self.url(QUERY_PATH))
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body)
                    .timeout(GREP_REQUEST_TIMEOUT),
            )
            .await
            .map_err(|error| {
                RemoteError::new(
                    EXIT_GENERIC,
                    request_failure_message("Orbit request", &error),
                )
            })?;
        let status = response.status().as_u16();
        let retry_after = retry_after_header(&response);
        let body = read_body(response).await?;
        match status {
            200..=299 | 400 => Ok((status, body)),
            _ => Err(map_http_error_with_retry_after(
                status,
                &String::from_utf8_lossy(&body),
                retry_after.as_deref(),
            )),
        }
    }

    pub(crate) async fn graphql<Q, V>(
        &self,
        operation: &Operation<Q, V>,
    ) -> Result<Option<GraphQlResponse<Q, ErrorExtensions>>, RemoteError>
    where
        Q: DeserializeOwned,
        V: Serialize,
    {
        self.graphql_with_policy(operation, Policy::READ_ONLY).await
    }

    pub(crate) async fn graphql_with_policy<Q, V>(
        &self,
        operation: &Operation<Q, V>,
        policy: Policy,
    ) -> Result<Option<GraphQlResponse<Q, ErrorExtensions>>, RemoteError>
    where
        Q: DeserializeOwned,
        V: Serialize,
    {
        if Api::selected() == Some(Api::Rest) {
            return Ok(None);
        }
        let request = serde_json::to_vec(operation).map_err(|error| {
            RemoteError::new(
                EXIT_GENERIC,
                format!("could not encode GraphQL query: {error}"),
            )
        })?;
        let body = self.post_json(GRAPHQL_PATH, request, policy).await?;
        let response: GraphQlResponse<Q, ErrorExtensions> =
            serde_json::from_slice(&body).map_err(|error| {
                RemoteError::new(
                    EXIT_GENERIC,
                    format!("unexpected GraphQL response: {error}"),
                )
            })?;
        let api = Api::remember_from(response.errors.as_deref().unwrap_or_default());
        Ok((api == Api::Graphql).then_some(response))
    }

    async fn post_json(
        &self,
        path: &str,
        body: Vec<u8>,
        policy: Policy,
    ) -> Result<Vec<u8>, RemoteError> {
        self.post_json_with_headers(path, body, &[], policy).await
    }

    async fn post_json_with_headers(
        &self,
        path: &str,
        body: Vec<u8>,
        extra_headers: &[(&str, &str)],
        policy: Policy,
    ) -> Result<Vec<u8>, RemoteError> {
        let mut req = self
            .http
            .post(self.url(path))
            .header(reqwest::header::CONTENT_TYPE, "application/json");
        for (name, value) in extra_headers {
            req = req.header(*name, *value);
        }
        let response = self.send(req.body(body), policy).await?;
        read_body(response).await
    }

    pub(crate) async fn get_bytes(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Vec<u8>, RemoteError> {
        let response = self
            .send(
                self.http.get(self.url(path)).query(params),
                Policy::READ_ONLY,
            )
            .await?;
        read_body(response).await
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.endpoint.base_url.trim_end_matches('/'))
    }

    async fn send(
        &self,
        request: reqwest::RequestBuilder,
        policy: Policy,
    ) -> Result<reqwest::Response, RemoteError> {
        let max_retries = if self.retries_enabled {
            retry::max_retries()
        } else {
            0
        };
        self.ensure_reachable()?;
        let mut retries = 0_u32;
        let mut waited = Duration::ZERO;
        let mut pending = Some(request);
        loop {
            let current = pending.take().expect("a request remains");
            pending = current.try_clone().filter(|_| retries < max_retries);
            let retryable = match self.send_raw(current).await {
                Ok(response) if response.status().is_success() => return Ok(response),
                Ok(response) => {
                    let status = response.status().as_u16();
                    let retry_after_raw = retry_after_header(&response);
                    let retry_after = retry_after_raw
                        .as_deref()
                        .and_then(|value| retry::parse_retry_after(value, SystemTime::now()));
                    let body = response.text().await.unwrap_or_default();
                    let mut error =
                        map_http_error_with_retry_after(status, &body, retry_after_raw.as_deref());
                    if status == 429 {
                        error
                            .message
                            .push_str(&retry::rate_limit_note(retries, retry_after));
                    }
                    if pending.is_none() || !retry::is_retryable_status(status, policy) {
                        return Err(error);
                    }
                    (format!("HTTP {status}"), retry_after, error)
                }
                Err(error) => {
                    let failure = RemoteError::new(
                        EXIT_GENERIC,
                        request_failure_message("Orbit request", &error),
                    );
                    // A connect timeout means the host drops packets: retrying
                    // would pay the timeout again, so it fails fast instead.
                    if pending.is_none() || !error.is_connect() || error.is_timeout() {
                        return Err(failure);
                    }
                    ("connection failed".to_string(), None, failure)
                }
            };
            let (reason, retry_after, error) = retryable;
            retries += 1;
            let Some(delay) = retry::next_delay(retries, retry_after, waited, policy.wait_budget)
            else {
                return Err(error);
            };
            eprintln!(
                "orbit: {reason}; retrying in {:.1}s (retry {retries}/{max_retries})",
                delay.as_secs_f32()
            );
            tokio::time::sleep(delay).await;
            waited += delay;
        }
    }

    async fn send_authenticated(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, RemoteError> {
        self.ensure_reachable()?;
        self.send_raw(request).await.map_err(|e| {
            RemoteError::new(EXIT_GENERIC, request_failure_message("Orbit request", &e))
        })
    }

    async fn send_raw(
        &self,
        request: reqwest::RequestBuilder,
    ) -> reqwest::Result<reqwest::Response> {
        let request_id = crate::telemetry::invocation_id();
        let session_id = agent_session_id();
        let mut builder = request
            .header("X-Request-ID", &request_id)
            .header("X-Orbit-Request-Id", &request_id)
            .header(
                self.endpoint.header_name.as_str(),
                self.endpoint.header_value.as_str(),
            );
        if let Some(session_id) = &session_id {
            builder = builder.header("X-Orbit-Session-Id", session_id);
        }
        let result = builder.send().await;
        self.remember_reachability(&result);
        result
    }

    fn ensure_reachable(&self) -> Result<(), RemoteError> {
        let unreachable = UNREACHABLE.lock().unwrap_or_else(PoisonError::into_inner);
        match unreachable.get(&self.endpoint.base_url) {
            Some(cause) => Err(RemoteError::new(
                EXIT_GENERIC,
                format!(
                    "Orbit request skipped because the GitLab instance is unreachable: {cause}"
                ),
            )),
            None => Ok(()),
        }
    }

    fn remember_reachability(&self, result: &reqwest::Result<reqwest::Response>) {
        let mut unreachable = UNREACHABLE.lock().unwrap_or_else(PoisonError::into_inner);
        match result {
            Err(error) if error.is_connect() => {
                unreachable.insert(
                    self.endpoint.base_url.clone(),
                    request_failure_message("an earlier request", error),
                );
            }
            Ok(_) => {
                unreachable.remove(&self.endpoint.base_url);
            }
            Err(_) => {}
        }
    }
}

fn retry_after_header(response: &reqwest::Response) -> Option<String> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn request_failure_message(action: &str, error: &reqwest::Error) -> String {
    if error.is_timeout() {
        return format!("{action} timed out: {error}");
    }
    let mut message = format!("{action} failed: {error}");
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        let _ = write!(message, ": {cause}");
        source = cause.source();
    }
    message
}

#[derive(Deserialize)]
struct CredentialHelperResponse {
    #[serde(rename = "type")]
    response_type: String,
    instance_url: Option<String>,
    token: Option<CredentialHelperToken>,
}

#[derive(Deserialize)]
struct CredentialHelperToken {
    token: String,
}

fn is_local_host(host: &str) -> bool {
    let host = host.trim_end_matches('.');
    host == "localhost"
        || [".localhost", ".test", ".local", ".internal"]
            .iter()
            .any(|suffix| host.ends_with(suffix))
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn resolve_endpoint(
    get_env: impl Fn(&str) -> Option<String>,
    credential_helper: impl FnOnce() -> Option<ResolvedEndpoint>,
) -> anyhow::Result<ResolvedEndpoint> {
    let non_empty = |key: &str| get_env(key).filter(|value| !value.is_empty());

    if let (Some(base_url), Some(header_name), Some(header_value)) = (
        non_empty("ORBIT_API_BASE_URL"),
        non_empty("ORBIT_AUTH_HEADER_NAME"),
        non_empty("ORBIT_AUTH_HEADER_VALUE"),
    ) {
        validate_base_url("ORBIT_API_BASE_URL", &base_url)?;
        return Ok(ResolvedEndpoint {
            base_url,
            header_name,
            header_value,
        });
    }

    if let Some(token) = non_empty("GITLAB_TOKEN") {
        let base_url =
            non_empty("GITLAB_URL").unwrap_or_else(|| DEFAULT_GITLAB_BASE_URL.to_string());
        let url = validate_base_url("GITLAB_URL", &base_url)?;
        if url.scheme() == "http" && !url.host_str().is_some_and(is_local_host) {
            eprintln!(
                "warning: GITLAB_URL is not https ({base_url}); the token will be sent in plaintext"
            );
        }
        return Ok(ResolvedEndpoint {
            base_url,
            header_name: "Authorization".to_string(),
            header_value: format!("Bearer {token}"),
        });
    }

    if let Some(endpoint) = credential_helper() {
        validate_base_url(
            "glab auth credential-helper instance_url",
            &endpoint.base_url,
        )?;
        return Ok(endpoint);
    }

    Err(MissingCredential.into())
}

fn validate_base_url(source: &str, base_url: &str) -> anyhow::Result<reqwest::Url> {
    reqwest::Url::parse(base_url)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.host_str().is_some())
        .ok_or_else(|| anyhow::anyhow!("{source} must be an absolute https URL (got `{base_url}`)"))
}

#[derive(Debug)]
struct MissingCredential;

impl std::fmt::Display for MissingCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "no Orbit credential found\n\n\
         Set ORBIT_API_BASE_URL, ORBIT_AUTH_HEADER_NAME, and ORBIT_AUTH_HEADER_VALUE,\n\
         set GITLAB_TOKEN with an optional GITLAB_URL, or run `glab auth login` so the\n\
         credential-helper can provide a token. Running through `glab orbit` works too.",
        )
    }
}

impl std::error::Error for MissingCredential {}

impl OrbitClient {
    pub(crate) async fn schema_overview(&self, request: Vec<u8>) -> Option<String> {
        let client = self.clone().without_retries();
        let body = tokio::time::timeout(SHORT_REQUEST_TIMEOUT, client.query_raw(request))
            .await
            .ok()?
            .ok()?;
        String::from_utf8(body).ok()
    }
}

pub(crate) fn block_on_short<T, F>(future: F) -> Option<T>
where
    T: Send + 'static,
    F: std::future::Future<Output = Result<T, RemoteError>> + Send + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .ok()?;
        runtime.block_on(async {
            tokio::time::timeout(SHORT_REQUEST_TIMEOUT, future)
                .await
                .ok()?
                .ok()
        })
    })
    .join()
    .ok()
    .flatten()
}

fn resolve_via_credential_helper(dir: &Path) -> Option<ResolvedEndpoint> {
    static CACHED: LazyLock<Mutex<HashMap<PathBuf, Option<ResolvedEndpoint>>>> =
        LazyLock::new(Default::default);

    let key = dunce::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    if let Some(cached) = CACHED.lock().ok()?.get(&key) {
        return cached.clone();
    }
    let resolved = std::process::Command::new("glab")
        .args(["auth", "credential-helper"])
        .current_dir(&key)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| parse_credential_helper_response(&output.stdout));
    CACHED.lock().ok()?.insert(key, resolved.clone());
    resolved
}

fn parse_credential_helper_response(json: &[u8]) -> Option<ResolvedEndpoint> {
    let resp: CredentialHelperResponse = serde_json::from_slice(json).ok()?;
    if resp.response_type != "success" {
        return None;
    }

    let token = resp.token?;
    let base_url = resp
        .instance_url
        .unwrap_or_else(|| DEFAULT_GITLAB_BASE_URL.to_string());

    Some(ResolvedEndpoint {
        base_url,
        header_name: "Authorization".to_string(),
        header_value: format!("Bearer {}", token.token),
    })
}

fn build_user_agent(get_env: impl Fn(&str) -> Option<String>) -> String {
    let mut ua = format!(
        "orbit/{} ({}, {})",
        crate::version::get(),
        std::env::consts::OS,
        std::env::consts::ARCH,
    );
    if let Some(distribution) = crate::telemetry::detect_distribution(&get_env) {
        ua.push_str(" Distribution/");
        ua.push_str(distribution);
    }
    if let Some(agent) = crate::telemetry::detect_coding_agent(get_env) {
        ua.push_str(" Coding-Agent/");
        ua.push_str(&agent);
    }
    ua
}

fn agent_session_id() -> Option<String> {
    ["CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID"]
        .iter()
        .find_map(|key| {
            std::env::var(key)
                .ok()
                .filter(|value| crate::telemetry::is_safe_identifier(value))
        })
}

async fn read_body(response: reqwest::Response) -> Result<Vec<u8>, RemoteError> {
    response.bytes().await.map(|b| b.to_vec()).map_err(|e| {
        RemoteError::new(
            EXIT_GENERIC,
            request_failure_message("reading Orbit response body", &e),
        )
    })
}

#[cfg(test)]
mod tests {

    use super::*;
    use std::collections::HashMap;

    #[tokio::test]
    async fn a_client_without_retries_sends_a_rate_limited_request_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let served = tokio::spawn(async move {
            let mut count = 0_u32;
            while let Ok(Ok((mut stream, _))) =
                tokio::time::timeout(Duration::from_secs(2), listener.accept()).await
            {
                count += 1;
                let _ = stream.read(&mut [0; 4096]).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 429 X\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            }
            count
        });
        let client = OrbitClient::new(ResolvedEndpoint {
            base_url,
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap()
        .without_retries();

        assert!(client.query_raw(b"{}".to_vec()).await.is_err());
        assert_eq!(served.await.unwrap(), 1);
    }

    #[tokio::test]
    async fn unresponsive_host_reports_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let client = OrbitClient::new(ResolvedEndpoint {
            base_url: base_url.clone(),
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap();

        let error = client
            .send_authenticated(
                client
                    .http
                    .get(&base_url)
                    .timeout(Duration::from_millis(100)),
            )
            .await
            .unwrap_err();

        assert!(
            error.to_string().starts_with("Orbit request timed out"),
            "{error}"
        );
        drop(listener);
    }

    #[tokio::test]
    async fn stalled_body_reports_timeout() {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nabc")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let client = OrbitClient::new(ResolvedEndpoint {
            base_url: base_url.clone(),
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap();

        let response = client
            .send_authenticated(
                client
                    .http
                    .get(&base_url)
                    .timeout(Duration::from_millis(200)),
            )
            .await
            .unwrap();
        let error = read_body(response).await.unwrap_err();

        assert!(
            error
                .to_string()
                .starts_with("reading Orbit response body timed out"),
            "{error}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn refused_connection_includes_cause() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let client = OrbitClient::new(ResolvedEndpoint {
            base_url: base_url.clone(),
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap();

        let error = client
            .send_authenticated(client.http.get(&base_url))
            .await
            .unwrap_err();

        let message = error.to_string();
        assert!(!message.contains("timed out"), "{message}");
        assert!(message.contains("tcp connect error"), "{message}");
    }

    #[tokio::test]
    async fn failed_connection_skips_later_requests_to_the_same_instance() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let client = OrbitClient::new(ResolvedEndpoint {
            base_url,
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap()
        .without_retries();

        let first = client.query_raw(b"{}".to_vec()).await.unwrap_err();
        let query = client.query_raw(b"{}".to_vec()).await.unwrap_err();
        let skill = client.get_skill("orbit", None).await.err().unwrap();
        let grep = client.grep_query(b"{}".to_vec()).await.unwrap_err();

        assert!(first.to_string().contains("tcp connect error"), "{first}");
        for later in [query, skill, grep] {
            let message = later.to_string();
            assert!(
                message.starts_with(
                    "Orbit request skipped because the GitLab instance is unreachable"
                ),
                "{message}"
            );
            assert!(message.contains("tcp connect error"), "{message}");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn connect_timeout_fails_once_and_skips_later_requests() {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(0).unwrap();
        let address = listener.local_addr().unwrap();
        let _queued = std::net::TcpStream::connect(address).unwrap();
        let connect_timeout = Duration::from_millis(300);
        let mut client = OrbitClient::new(ResolvedEndpoint {
            base_url: format!("http://{address}"),
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap();
        client.http = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .unwrap();

        let started = std::time::Instant::now();
        let first = client.get_grep(&[]).await.unwrap_err();
        let elapsed = started.elapsed();
        let later = client.get_grep(&[]).await.unwrap_err();

        assert!(
            first.to_string().starts_with("Orbit request timed out"),
            "{first}"
        );
        assert!(elapsed < connect_timeout * 2, "retried: took {elapsed:?}");
        assert!(
            later
                .to_string()
                .starts_with("Orbit request skipped because the GitLab instance is unreachable"),
            "{later}"
        );
    }

    #[tokio::test]
    async fn a_successful_retry_stops_skipping_the_instance() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let client = OrbitClient::new(ResolvedEndpoint {
            base_url: format!("http://{address}"),
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap();

        let retried = tokio::spawn({
            let client = client.clone();
            async move { client.query_raw(b"{}".to_vec()).await }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while client.ensure_reachable().is_ok() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the refused first attempt marks the instance");
        let listener = tokio::net::TcpListener::bind(address).await.unwrap();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream.read(&mut [0; 4096]).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await;
            }
        });

        assert_eq!(retried.await.unwrap().unwrap(), b"{}");
        assert_eq!(client.query_raw(b"{}".to_vec()).await.unwrap(), b"{}");
        server.abort();
    }

    #[tokio::test]
    async fn request_timeout_does_not_skip_later_requests() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let client = OrbitClient::new(ResolvedEndpoint {
            base_url: base_url.clone(),
            header_name: "Private-Token".into(),
            header_value: "t".into(),
        })
        .unwrap();

        for _ in 0..2 {
            let error = client
                .send_authenticated(
                    client
                        .http
                        .get(&base_url)
                        .timeout(Duration::from_millis(100)),
                )
                .await
                .unwrap_err();
            assert!(
                error.to_string().starts_with("Orbit request timed out"),
                "{error}"
            );
        }
        drop(listener);
    }

    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    #[test]
    fn orbit_triplet_takes_precedence() {
        let endpoint = resolve_endpoint(
            env_from(&[
                ("ORBIT_API_BASE_URL", "https://example.test"),
                ("ORBIT_AUTH_HEADER_NAME", "Private-Token"),
                ("ORBIT_AUTH_HEADER_VALUE", "glpat-xyz"),
                ("GITLAB_TOKEN", "ignored"),
            ]),
            || panic!("helper must not run"),
        )
        .expect("triplet resolves");
        assert_eq!(endpoint.base_url, "https://example.test");
        assert_eq!(endpoint.header_name, "Private-Token");
        assert_eq!(endpoint.header_value, "glpat-xyz");
    }

    fn helper_endpoint() -> ResolvedEndpoint {
        ResolvedEndpoint {
            base_url: "https://helper.test".to_string(),
            header_name: "Authorization".to_string(),
            header_value: "Bearer helper".to_string(),
        }
    }

    #[test]
    fn gitlab_token_skips_the_credential_helper() {
        let endpoint = resolve_endpoint(
            env_from(&[
                ("GITLAB_TOKEN", "glpat-abc"),
                ("GITLAB_URL", "https://gl.test"),
            ]),
            || panic!("helper must not run"),
        )
        .expect("token resolves");
        assert_eq!(endpoint.base_url, "https://gl.test");
        assert_eq!(endpoint.header_value, "Bearer glpat-abc");
    }

    #[test]
    fn partial_orbit_triplet_falls_through_to_the_helper() {
        let endpoint = resolve_endpoint(
            env_from(&[("ORBIT_API_BASE_URL", "https://example.test")]),
            || Some(helper_endpoint()),
        )
        .expect("helper resolves");
        assert_eq!(endpoint.base_url, "https://helper.test");
    }

    #[test]
    fn gitlab_token_falls_back_to_bearer() {
        let endpoint = resolve_endpoint(env_from(&[("GITLAB_TOKEN", "glpat-abc")]), || None)
            .expect("token resolves");
        assert_eq!(endpoint.base_url, "https://gitlab.com");
        assert_eq!(endpoint.header_name, "Authorization");
        assert_eq!(endpoint.header_value, "Bearer glpat-abc");
    }

    #[test]
    fn gitlab_url_overrides_default_base() {
        let endpoint = resolve_endpoint(
            env_from(&[
                ("GITLAB_TOKEN", "glpat-abc"),
                ("GITLAB_URL", "https://gitlab.example.com"),
            ]),
            || None,
        )
        .expect("token resolves");
        assert_eq!(endpoint.base_url, "https://gitlab.example.com");
    }

    #[test]
    fn partial_orbit_triplet_falls_through_to_error() {
        let result = resolve_endpoint(
            env_from(&[("ORBIT_API_BASE_URL", "https://example.test")]),
            || None,
        );
        assert!(result.is_err());
    }

    #[test]
    fn no_credential_is_a_clear_error() {
        let result = resolve_endpoint(env_from(&[]), || None);
        assert!(result.is_err());
    }

    #[test]
    fn scheme_less_gitlab_url_is_rejected_with_a_clear_error() {
        for url in ["gitlab.com", "gitlab.com:8080", "ftp://gitlab.com"] {
            let error = resolve_endpoint(
                env_from(&[("GITLAB_TOKEN", "t"), ("GITLAB_URL", url)]),
                || None,
            )
            .err()
            .unwrap();
            assert!(!error.is::<MissingCredential>());
            assert_eq!(
                error.to_string(),
                format!("GITLAB_URL must be an absolute https URL (got `{url}`)")
            );
        }
    }

    #[test]
    fn scheme_less_helper_instance_url_is_rejected() {
        let error = resolve_endpoint(env_from(&[]), || {
            Some(ResolvedEndpoint {
                base_url: "gitlab.com".to_string(),
                ..helper_endpoint()
            })
        })
        .err()
        .unwrap();
        assert_eq!(
            error.to_string(),
            "glab auth credential-helper instance_url must be an absolute https URL (got `gitlab.com`)"
        );
    }

    #[test]
    fn http_gitlab_url_is_accepted() {
        let endpoint = resolve_endpoint(
            env_from(&[
                ("GITLAB_TOKEN", "t"),
                ("GITLAB_URL", "http://localhost:3000"),
            ]),
            || None,
        )
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(endpoint.base_url, "http://localhost:3000");
    }

    #[test]
    fn credential_helper_success_with_pat() {
        let json = br#"{"type":"success","instance_url":"https://gitlab.example.com","token":{"type":"pat","token":"glpat-abc"}}"#;
        let ep = parse_credential_helper_response(json).expect("parses success");
        assert_eq!(ep.base_url, "https://gitlab.example.com");
        assert_eq!(ep.header_name, "Authorization");
        assert_eq!(ep.header_value, "Bearer glpat-abc");
    }

    #[test]
    fn credential_helper_success_with_oauth2() {
        let json = br#"{"type":"success","instance_url":"https://gitlab.com","token":{"type":"oauth2","token":"oauth-tok","expiry_timestamp":"2026-01-01T00:00:00Z"}}"#;
        let ep = parse_credential_helper_response(json).expect("parses success");
        assert_eq!(ep.base_url, "https://gitlab.com");
        assert_eq!(ep.header_value, "Bearer oauth-tok");
    }

    #[test]
    fn credential_helper_defaults_to_gitlab_com_when_instance_url_missing() {
        let json = br#"{"type":"success","token":{"type":"pat","token":"glpat-xyz"}}"#;
        let ep = parse_credential_helper_response(json).expect("parses success");
        assert_eq!(ep.base_url, "https://gitlab.com");
    }

    #[test]
    fn credential_helper_error_response_returns_none() {
        let json = br#"{"type":"error","message":"glab is not authenticated"}"#;
        assert!(parse_credential_helper_response(json).is_none());
    }

    #[test]
    fn credential_helper_malformed_json_returns_none() {
        assert!(parse_credential_helper_response(b"not json").is_none());
    }

    #[test]
    fn credential_helper_missing_token_returns_none() {
        let json = br#"{"type":"success","instance_url":"https://gitlab.com"}"#;
        assert!(parse_credential_helper_response(json).is_none());
    }

    #[test]
    fn user_agent_without_coding_agent() {
        let ua = build_user_agent(env_from(&[]));
        let expected = format!(
            "orbit/{} ({}, {})",
            crate::version::get(),
            std::env::consts::OS,
            std::env::consts::ARCH,
        );
        assert_eq!(ua, expected);
    }

    #[test]
    fn user_agent_with_coding_agent() {
        let ua = build_user_agent(env_from(&[("CLAUDECODE", "1")]));
        assert!(
            ua.ends_with(" Coding-Agent/claude-code"),
            "expected Coding-Agent suffix, got: {ua}"
        );
    }

    #[test]
    fn user_agent_under_glab() {
        let ua = build_user_agent(env_from(&[
            ("GITLAB_ORBIT_DISTRIBUTION", "glab"),
            ("CLAUDECODE", "1"),
        ]));
        assert!(
            ua.ends_with(" Distribution/glab Coding-Agent/claude-code"),
            "expected glab distribution before the Coding-Agent suffix, got: {ua}"
        );
    }
}
