use ontology::InternalVisibility;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::{AuthorizedPath, QueryType, Realm, SecurityContext};
use query_engine::pipeline::PipelineError;
use tonic::Status;

use super::Claims;

const ADMIN_ORG_ROOT_ACCESS_LEVEL: u32 = 50;

#[derive(Debug, thiserror::Error)]
pub enum SecurityContextError {
    #[error("missing organization_id in claims")]
    MissingOrganization,
    #[error("no enabled namespaces for this user")]
    NoEnabledNamespaces,
    #[error("{0}")]
    Invalid(String),
}

impl From<SecurityContextError> for PipelineError {
    fn from(error: SecurityContextError) -> Self {
        match error {
            SecurityContextError::NoEnabledNamespaces => Self::NoEnabledNamespaces,
            other => Self::Security(other.to_string()),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ExactGrantPolicy {
    Query(Option<QueryType>),
    Status,
}

pub fn restrict_exact_grants(
    mut security_context: SecurityContext,
    policy: ExactGrantPolicy,
) -> SecurityContext {
    match policy {
        ExactGrantPolicy::Query(Some(query_type)) if query_type != QueryType::Aggregation => {}
        ExactGrantPolicy::Query(_) => {
            for path in &mut security_context.traversal_paths {
                path.exact_scopes.clear();
            }
        }
        ExactGrantPolicy::Status => {
            for path in &mut security_context.traversal_paths {
                path.exact_scopes.retain(|visibility| {
                    matches!(
                        visibility,
                        InternalVisibility::Group | InternalVisibility::Project
                    )
                });
            }
        }
    }
    security_context
}

fn parse_realm(claims: &Claims) -> Option<Realm> {
    claims
        .realm
        .as_deref()
        .and_then(|s| serde_json::from_value(serde_json::Value::String(s.to_string())).ok())
}

fn grants_internal_access(claims: &Claims, realm: Option<Realm>) -> bool {
    claims.internal_access
        && !claims.admin
        && matches!(realm, Some(Realm::SelfManaged | Realm::Dedicated))
}

pub fn build_security_context(
    claims: &Claims,
    visible_paths: &[AuthorizedPath],
) -> Result<SecurityContext, SecurityContextError> {
    let realm = parse_realm(claims);
    build_context(
        claims,
        realm,
        grants_internal_access(claims, realm),
        visible_paths,
    )
}

fn build_context(
    claims: &Claims,
    realm: Option<Realm>,
    internal_access: bool,
    visible_paths: &[AuthorizedPath],
) -> Result<SecurityContext, SecurityContextError> {
    let org_id = claims
        .organization_id
        .ok_or(SecurityContextError::MissingOrganization)? as i64;

    let mut traversal_paths = if claims.admin {
        vec![AuthorizedPath::new(
            format!("{org_id}/"),
            ADMIN_ORG_ROOT_ACCESS_LEVEL,
        )]
    } else {
        claims
            .group_traversal_ids
            .iter()
            .map(|tp| AuthorizedPath::with_access_levels(tp.path.clone(), tp.access_levels.clone()))
            .collect()
    };
    if internal_access {
        let org_prefix = format!("{org_id}/");
        traversal_paths.extend(
            visible_paths
                .iter()
                .filter(|visible| visible.path.as_str().starts_with(&org_prefix))
                .cloned(),
        );
    }
    if traversal_paths.is_empty() {
        return Err(SecurityContextError::NoEnabledNamespaces);
    }

    SecurityContext::new_with_roles(org_id, traversal_paths)
        .map(|sc| {
            sc.with_role(claims.admin, claims.min_access_level)
                .with_realm(realm)
                .with_team_member(claims.is_gitlab_team_member.unwrap_or(false))
        })
        .map_err(|e| SecurityContextError::Invalid(e.to_string()))
}

pub(crate) const MAX_STATUS_PATHS: usize = 100;

#[derive(Debug)]
pub struct StatusAuthorization {
    pub paths: Vec<TraversalPath>,
    pub security_context: SecurityContext,
}

pub fn authorize_status_request(
    claims: &Claims,
    requested_paths: &[String],
    visible_paths: &[AuthorizedPath],
) -> Result<StatusAuthorization, Status> {
    if requested_paths.is_empty() || requested_paths.len() > MAX_STATUS_PATHS {
        return Err(Status::invalid_argument(format!(
            "traversal_paths must hold 1 to {MAX_STATUS_PATHS} paths"
        )));
    }

    let realm = parse_realm(claims);
    let internal_access = grants_internal_access(claims, realm);
    let paths = requested_paths
        .iter()
        .map(|path| {
            let path = TraversalPath::new_unchecked(path);
            path.validate().map_err(Status::invalid_argument)?;
            authorize_path(claims, &path, internal_access)?;
            Ok(path)
        })
        .collect::<Result<Vec<_>, Status>>()?;

    let security_context = build_context(claims, realm, internal_access, visible_paths)
        .map_err(|e| Status::permission_denied(e.to_string()))?;
    Ok(StatusAuthorization {
        paths,
        security_context: restrict_exact_grants(security_context, ExactGrantPolicy::Status),
    })
}

fn authorize_path(
    claims: &Claims,
    requested_path: &TraversalPath,
    internal_access: bool,
) -> Result<(), Status> {
    if claims.admin {
        return Ok(());
    }

    let authorized_paths: Vec<&TraversalPath> = claims
        .group_traversal_ids
        .iter()
        .map(|tp| &tp.path)
        .collect();
    let in_callers_organization = claims
        .organization_id
        .is_some_and(|org| requested_path.organization_id() == i64::try_from(org).ok());

    if requested_path.is_within_scope(&authorized_paths)
        || (internal_access && in_callers_organization)
    {
        return Ok(());
    }
    Err(Status::permission_denied(
        "traversal_path is not within any authorized scope",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::TraversalPathClaim;
    use ontology::InternalVisibility;
    use orbit_utils::traversal_path::TraversalPath;
    use query_engine::compiler::PathMatch;

    fn make_claims(
        admin: bool,
        group_traversal_ids: Vec<TraversalPathClaim>,
        organization_id: Option<u64>,
    ) -> Claims {
        Claims {
            sub: "user:1".to_string(),
            iss: "gitlab".to_string(),
            aud: "gitlab-knowledge-graph".to_string(),
            iat: 0,
            exp: i64::MAX,
            user_id: 1,
            username: "test_user".to_string(),
            admin,
            organization_id,
            min_access_level: Some(20),
            group_traversal_ids,
            source_type: crate::auth::SourceType::Rest,
            ai_session_id: None,
            request_id: None,
            instance_id: None,
            unique_instance_id: None,
            instance_version: None,
            global_user_id: None,
            host_name: None,
            root_namespace_id: None,
            billing_entity_type: None,
            billing_entity_id: None,
            deployment_type: None,
            realm: None,
            internal_access: false,
            is_gitlab_team_member: None,
            orbit_quota_exempt: None,
            user_type: None,
            token_type: None,
            license_checksum: None,
        }
    }

    #[test]
    fn admin_gets_org_root_at_owner() {
        let claims = make_claims(true, vec![], Some(42));
        let ctx = build_security_context(&claims, &[]).unwrap();
        assert_eq!(ctx.org_id, 42);
        assert_eq!(ctx.traversal_paths.len(), 1);
        assert_eq!(ctx.traversal_paths[0].path, "42/");
        assert_eq!(
            ctx.traversal_paths[0].access_levels,
            vec![ADMIN_ORG_ROOT_ACCESS_LEVEL]
        );
    }

    #[test]
    fn missing_org_id_returns_error() {
        let claims = make_claims(true, vec![], None);
        let err = build_security_context(&claims, &[]).unwrap_err();
        assert!(matches!(err, SecurityContextError::MissingOrganization));
    }

    #[test]
    fn non_admin_empty_paths_returns_error() {
        let claims = make_claims(false, vec![], Some(1));
        let err = build_security_context(&claims, &[]).unwrap_err();
        assert!(matches!(err, SecurityContextError::NoEnabledNamespaces));
    }

    #[test]
    fn non_admin_maps_traversal_paths() {
        let claims = make_claims(
            false,
            vec![
                TraversalPathClaim {
                    path: TraversalPath::new_unchecked("1/22/"),
                    access_levels: vec![20],
                },
                TraversalPathClaim {
                    path: TraversalPath::new_unchecked("1/33/"),
                    access_levels: vec![30],
                },
            ],
            Some(1),
        );
        let ctx = build_security_context(&claims, &[]).unwrap();
        assert_eq!(ctx.org_id, 1);
        assert_eq!(ctx.prefix_paths_at_least(20), vec!["1/22/", "1/33/"]);
        assert_eq!(ctx.prefix_paths_at_least(30), vec!["1/33/"]);
        assert!(ctx.prefix_paths_at_least(50).is_empty());
    }

    #[test]
    fn non_admin_cross_org_paths() {
        let claims = make_claims(
            false,
            vec![
                TraversalPathClaim {
                    path: TraversalPath::new_unchecked("1/22/"),
                    access_levels: vec![20],
                },
                TraversalPathClaim {
                    path: TraversalPath::new_unchecked("2000271/122276018/"),
                    access_levels: vec![20],
                },
            ],
            Some(1),
        );
        let ctx = build_security_context(&claims, &[]).unwrap();
        assert_eq!(ctx.org_id, 1);
        assert_eq!(
            ctx.prefix_paths_at_least(20),
            vec!["1/22/", "2000271/122276018/"]
        );
    }

    #[test]
    fn non_admin_preserves_access_levels() {
        let claims = make_claims(
            false,
            vec![
                TraversalPathClaim {
                    path: TraversalPath::new_unchecked("1/22/"),
                    access_levels: vec![20],
                },
                TraversalPathClaim {
                    path: TraversalPath::new_unchecked("1/33/"),
                    access_levels: vec![20],
                },
            ],
            Some(1),
        );
        let ctx = build_security_context(&claims, &[]).unwrap();
        let paths: Vec<&str> = ctx
            .traversal_paths
            .iter()
            .map(|tp| tp.path.as_str())
            .collect();
        assert_eq!(paths, vec!["1/22/", "1/33/"]);
        assert!(
            ctx.traversal_paths
                .iter()
                .all(|tp| tp.access_levels == vec![20])
        );
    }

    #[test]
    fn exact_access_levels_propagate() {
        let claims = make_claims(
            false,
            vec![TraversalPathClaim {
                path: TraversalPath::new_unchecked("1/22/"),
                access_levels: vec![20, 25],
            }],
            Some(1),
        );
        let ctx = build_security_context(&claims, &[]).unwrap();
        assert_eq!(ctx.traversal_paths[0].access_levels, vec![20, 25]);
        assert_eq!(ctx.prefix_paths_at_least(20), vec!["1/22/"]);
        assert_eq!(ctx.prefix_paths_at_least(25), vec!["1/22/"]);
        assert!(ctx.prefix_paths_at_least(30).is_empty());
    }

    #[test]
    fn visible_paths_are_added_only_for_non_admin_internal_access_on_sm_or_dedicated() {
        let visible = [
            AuthorizedPath::exact("1/100/", 20, vec![InternalVisibility::Project]),
            AuthorizedPath::exact("2/200/", 20, vec![InternalVisibility::Project]),
        ];
        let member = TraversalPathClaim {
            path: TraversalPath::from("1/22/"),
            access_levels: vec![30],
        };
        let paths_for = |admin: bool, realm: &str, internal_access: bool, members: Vec<_>| {
            let mut claims = make_claims(admin, members, Some(1));
            claims.realm = Some(realm.into());
            claims.internal_access = internal_access;
            build_security_context(&claims, &visible).map(|ctx| {
                ctx.traversal_paths
                    .iter()
                    .map(|tp| (tp.path.as_str().to_string(), tp.match_kind))
                    .collect::<Vec<_>>()
            })
        };
        let prefix = PathMatch::Prefix;
        let exact = PathMatch::Exact;

        assert_eq!(
            paths_for(false, "self-managed", true, vec![member.clone()]).unwrap(),
            [("1/22/".to_string(), prefix), ("1/100/".to_string(), exact)]
        );
        assert_eq!(
            paths_for(false, "dedicated", true, vec![]).unwrap(),
            [("1/100/".to_string(), exact)]
        );
        for (admin, realm, internal_access) in [
            (false, "self-managed", false),
            (false, "saas", true),
            (true, "self-managed", true),
        ] {
            let paths = paths_for(admin, realm, internal_access, vec![member.clone()]).unwrap();
            assert!(paths.iter().all(|(_, kind)| *kind == prefix), "{paths:?}");
        }
        assert!(matches!(
            paths_for(false, "saas", true, vec![]),
            Err(SecurityContextError::NoEnabledNamespaces)
        ));
        assert!(matches!(
            build_security_context(
                &{
                    let mut claims = make_claims(false, vec![], Some(1));
                    claims.realm = Some("self-managed".into());
                    claims.internal_access = true;
                    claims
                },
                &[]
            ),
            Err(SecurityContextError::NoEnabledNamespaces)
        ));
    }

    #[test]
    fn exact_grants_survive_only_known_non_aggregations() {
        let context = || {
            SecurityContext::new_with_roles(
                1,
                vec![AuthorizedPath::exact(
                    "1/100/",
                    20,
                    vec![InternalVisibility::Project],
                )],
            )
            .unwrap()
        };
        let exact_count =
            |ctx: &SecurityContext| ctx.exact_paths_for(InternalVisibility::Project, 0).len();

        assert_eq!(
            exact_count(&restrict_exact_grants(
                context(),
                ExactGrantPolicy::Query(Some(QueryType::Traversal))
            )),
            1
        );
        assert_eq!(
            exact_count(&restrict_exact_grants(
                context(),
                ExactGrantPolicy::Query(Some(QueryType::Aggregation))
            )),
            0
        );
        assert_eq!(
            exact_count(&restrict_exact_grants(
                context(),
                ExactGrantPolicy::Query(None)
            )),
            0
        );
    }

    #[test]
    fn status_policy_keeps_only_group_and_project_exact_grants() {
        let context = SecurityContext::new_with_roles(
            1,
            vec![AuthorizedPath::exact(
                "1/100/",
                20,
                vec![
                    InternalVisibility::Group,
                    InternalVisibility::Project,
                    InternalVisibility::Code,
                ],
            )],
        )
        .unwrap();

        let restricted = restrict_exact_grants(context, ExactGrantPolicy::Status);

        assert_eq!(
            restricted.traversal_paths[0].exact_scopes,
            [InternalVisibility::Group, InternalVisibility::Project]
        );
    }
}
