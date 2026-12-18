use cynic::GraphQlError;

pub(crate) const EXIT_GENERIC: i32 = 1;
pub(crate) const EXIT_UNAVAILABLE: i32 = 2;
const EXIT_UNAUTHENTICATED: i32 = 3;
pub(crate) const EXIT_FORBIDDEN: i32 = 4;
pub(crate) const EXIT_RATE_LIMITED: i32 = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteError {
    pub exit_code: i32,
    pub message: String,
    pub retry_after: Option<String>,
}

impl RemoteError {
    pub(crate) fn new(exit_code: i32, message: impl Into<String>) -> Self {
        Self {
            exit_code,
            message: message.into(),
            retry_after: None,
        }
    }

    pub(crate) fn with_retry_after(mut self, retry_after: Option<String>) -> Self {
        self.retry_after = retry_after;
        self
    }
}

impl std::fmt::Display for RemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RemoteError {}

impl From<anyhow::Error> for RemoteError {
    fn from(err: anyhow::Error) -> Self {
        RemoteError::new(EXIT_GENERIC, format!("{err:#}"))
    }
}

pub(crate) fn map_http_error(status: u16, body: &str) -> RemoteError {
    map_http_error_with_retry_after(status, body, None)
}

pub(crate) fn map_http_error_with_retry_after(
    status: u16,
    body: &str,
    retry_after: Option<&str>,
) -> RemoteError {
    match status {
        404 => match parse_missing_resource(body) {
            Some(resource) => build_not_found_error(&resource),
            None => RemoteError::new(
                EXIT_UNAVAILABLE,
                "Orbit endpoint not available\n\n\
                 The `/api/v4/orbit/*` endpoints returned 404. The most likely cause is\n\
                 that the `knowledge_graph` feature flag is disabled for your user on this\n\
                 instance. Contact an instance administrator to enable it.",
            ),
        },
        401 => RemoteError::new(
            EXIT_UNAUTHENTICATED,
            "not authenticated\n\n\
             The Orbit API rejected the request with HTTP 401. Run `glab auth status`\n\
             to check your token, then `glab auth login` if it has expired.",
        ),
        403 if body.contains("No Orbit enabled namespaces") => RemoteError::new(
            EXIT_FORBIDDEN,
            "Orbit isn't enabled for any of your groups\n\n\
             GitLab context, search, and graph queries need Orbit turned on for a top-level\n\
             group you belong to. An Owner of the group can enable it in Orbit > Configuration.",
        ),
        403 => RemoteError::new(
            EXIT_FORBIDDEN,
            format!(
                "Orbit access denied\n\n\
                 The Orbit API rejected the request with HTTP 403{}.\n\
                 If your top-level groups have not enabled Orbit, an Owner of a group\n\
                 you belong to must enable it via Orbit > Configuration in the GitLab UI.",
                body_suffix(body)
            ),
        ),
        429 => {
            let retry_after = retry_after
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string);
            let retry_note = match retry_after.as_deref() {
                Some(value) if value.chars().all(|c| c.is_ascii_digit()) => {
                    format!(" (`Retry-After: {value}s`)")
                }
                Some(value) => format!(" (`Retry-After: {value}`)"),
                None => String::new(),
            };
            RemoteError::new(
                EXIT_RATE_LIMITED,
                format!(
                    "rate limited{retry_note}\n\n\
                     The Orbit API rejected the request with HTTP 429. Wait and try again, or\n\
                     batch via aggregation if you are running many small queries."
                ),
            )
            .with_retry_after(retry_after)
        }
        503 => RemoteError::new(
            EXIT_GENERIC,
            "Orbit service unavailable\n\n\
             The Orbit API returned HTTP 503. The underlying Orbit service is currently\n\
             unreachable; retry shortly or check the GitLab status page.",
        ),
        _ => RemoteError::new(
            EXIT_GENERIC,
            format!("Orbit API error (HTTP {status}){}", body_suffix(body)),
        ),
    }
}

pub(crate) fn build_not_found_error(resource: &str) -> RemoteError {
    RemoteError::new(
        EXIT_UNAVAILABLE,
        format!(
            "{resource} not found\n\n\
             The Orbit API found no {resource_lower} with this path or ID, or you\n\
             are not a member of it.",
            resource_lower = resource.to_lowercase()
        ),
    )
}

pub(crate) fn build_graphql_error<E>(context: &str, errors: &[GraphQlError<E>]) -> RemoteError {
    RemoteError::new(
        EXIT_GENERIC,
        format!("{context}: {}", join_messages(errors)),
    )
}

fn join_messages<E>(errors: &[GraphQlError<E>]) -> String {
    errors
        .iter()
        .map(|error| error.message.as_str())
        .collect::<Vec<_>>()
        .join("; ")
}

fn parse_missing_resource(body: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    let message = value.get("message")?.as_str()?;
    let resource = message.strip_prefix("404 ")?.strip_suffix(" Not Found")?;
    Some(resource.to_string())
}

fn body_suffix(body: &str) -> String {
    let message = serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|value| value.get("message")?.as_str().map(str::to_string));
    match (message, body.is_empty()) {
        (Some(message), _) => format!(": {message}"),
        (None, true) => String::new(),
        (None, false) => format!(": {body}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_status_maps_to_orbit_exit_codes() {
        assert_eq!(map_http_error(404, "").exit_code, EXIT_UNAVAILABLE);
        assert_eq!(map_http_error(401, "").exit_code, EXIT_UNAUTHENTICATED);
        assert_eq!(map_http_error(403, "").exit_code, EXIT_FORBIDDEN);
        assert_eq!(map_http_error(429, "").exit_code, EXIT_RATE_LIMITED);
        assert_eq!(map_http_error(503, "").exit_code, EXIT_GENERIC);
        assert_eq!(map_http_error(500, "").exit_code, EXIT_GENERIC);
    }

    #[test]
    fn a_user_without_orbit_groups_is_told_so() {
        let error = map_http_error(
            403,
            r#"{"message":"403 Forbidden - No Orbit enabled namespaces available"}"#,
        );

        assert_eq!(error.exit_code, EXIT_FORBIDDEN);
        assert_eq!(
            error.message.lines().next(),
            Some("Orbit isn't enabled for any of your groups")
        );
    }

    #[test]
    fn not_found_names_the_missing_resource() {
        let err = map_http_error(404, r#"{"message":"404 Namespace Not Found"}"#);
        assert_eq!(err.exit_code, EXIT_UNAVAILABLE);
        assert!(err.message.starts_with("Namespace not found"));
    }

    #[test]
    fn bare_not_found_points_at_the_feature_flag() {
        let err = map_http_error(404, r#"{"message":"404 Not Found"}"#);
        assert!(err.message.contains("`knowledge_graph` feature flag"));
    }

    #[test]
    fn forbidden_error_appends_server_body() {
        let err = map_http_error(403, "no enabled namespaces");
        assert!(err.message.contains("no enabled namespaces"));
    }

    #[test]
    fn generic_error_includes_status_and_body() {
        let err = map_http_error(500, "boom");
        assert!(err.message.contains("HTTP 500"));
        assert!(err.message.contains("boom"));
    }

    #[test]
    fn rate_limit_error_carries_retry_after() {
        let err = map_http_error_with_retry_after(429, "", Some("45"));
        assert_eq!(err.exit_code, EXIT_RATE_LIMITED);
        assert_eq!(err.retry_after.as_deref(), Some("45"));
        assert!(err.message.contains("Retry-After: 45s"), "{}", err.message);
    }
}
