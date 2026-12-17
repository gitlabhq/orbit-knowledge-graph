use std::sync::Arc;

use crate::auth::{Claims, ExactGrantPolicy, build_security_context, restrict_exact_grants};
use crate::path_visibility::PathVisibilityCache;

use query_engine::compiler::gql::ParsedQuery;
use query_engine::pipeline::{
    PipelineError, PipelineObserver, PipelineStage, QueryPipelineContext,
};

#[derive(Clone)]
pub struct SecurityStage;

impl PipelineStage for SecurityStage {
    type Input = ();
    type Output = ();

    async fn execute(
        &self,
        ctx: &mut QueryPipelineContext,
        obs: &mut dyn PipelineObserver,
    ) -> Result<Self::Output, PipelineError> {
        let claims = ctx
            .server_extensions
            .get::<Claims>()
            .ok_or_else(|| PipelineError::Security("Claims not found in server_extensions".into()))
            .inspect_err(|e| obs.record_error(e))?;
        let visible_paths = ctx
            .server_extensions
            .get::<Arc<PathVisibilityCache>>()
            .map(|cache| cache.visible_paths())
            .unwrap_or_default();
        let result = build_security_context(claims, &visible_paths)
            .map_err(PipelineError::from)
            .inspect_err(|e| obs.record_error(e))?;
        let query_type = ctx
            .phases
            .get::<ParsedQuery>()
            .map(|parsed| parsed.input.query_type);
        ctx.security_context = Some(restrict_exact_grants(
            result,
            ExactGrantPolicy::Query(query_type),
        ));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::auth::claims::TraversalPathClaim;
    use ontology::Ontology;
    use query_engine::pipeline::{NoOpObserver, TypeMap};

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

    fn pipeline_context(claims: Claims) -> QueryPipelineContext {
        let mut extensions = TypeMap::default();
        extensions.insert(claims);
        QueryPipelineContext {
            frontend: query_engine::compiler::Frontend::Gql,
            query: String::new(),
            compiled: None,
            ontology: Arc::new(Ontology::load_embedded().unwrap()),
            security_context: None,
            server_extensions: extensions,
            phases: TypeMap::default(),
        }
    }

    #[tokio::test]
    async fn populates_security_context_for_admin() {
        let claims = make_claims(true, vec![], Some(42));
        let mut ctx = pipeline_context(claims);
        let mut obs = NoOpObserver;

        SecurityStage.execute(&mut ctx, &mut obs).await.unwrap();

        let sc = ctx.security_context.unwrap();
        assert_eq!(sc.org_id, 42);
        assert_eq!(sc.traversal_paths[0].path, "42/");
    }

    #[tokio::test]
    async fn populates_security_context_for_non_admin() {
        let claims = make_claims(
            false,
            vec![TraversalPathClaim {
                path: orbit_utils::traversal_path::TraversalPath::new_unchecked("1/22/"),
                access_levels: vec![20],
            }],
            Some(1),
        );
        let mut ctx = pipeline_context(claims);
        let mut obs = NoOpObserver;

        SecurityStage.execute(&mut ctx, &mut obs).await.unwrap();

        let sc = ctx.security_context.unwrap();
        assert_eq!(sc.traversal_paths[0].path, "1/22/");
    }

    #[tokio::test]
    async fn missing_claims_returns_security_error() {
        let mut ctx = QueryPipelineContext {
            frontend: query_engine::compiler::Frontend::Gql,
            query: String::new(),
            compiled: None,
            ontology: Arc::new(Ontology::load_embedded().unwrap()),
            security_context: None,
            server_extensions: TypeMap::default(),
            phases: TypeMap::default(),
        };
        let mut obs = NoOpObserver;

        let err = SecurityStage.execute(&mut ctx, &mut obs).await.unwrap_err();
        assert!(matches!(err, PipelineError::Security(_)));
    }

    #[tokio::test]
    async fn invalid_claims_returns_security_error() {
        let claims = make_claims(false, vec![], Some(1));
        let mut ctx = pipeline_context(claims);
        let mut obs = NoOpObserver;

        let err = SecurityStage.execute(&mut ctx, &mut obs).await.unwrap_err();
        assert!(matches!(err, PipelineError::NoEnabledNamespaces));
    }

    async fn exact_project_paths(parsed_query: Option<&str>) -> usize {
        let mut claims = make_claims(
            false,
            vec![TraversalPathClaim {
                path: orbit_utils::traversal_path::TraversalPath::new_unchecked("1/22/"),
                access_levels: vec![20],
            }],
            Some(1),
        );
        claims.realm = Some("self-managed".into());
        claims.internal_access = true;
        let cache = PathVisibilityCache::new();
        cache.replace(vec![("1/100/".into(), 2)]);
        let mut ctx = pipeline_context(claims);
        ctx.server_extensions.insert(cache);
        if let Some(gql) = parsed_query {
            ctx.phases
                .insert(query_engine::compiler::gql::parse_query(gql).unwrap());
        }

        SecurityStage
            .execute(&mut ctx, &mut NoOpObserver)
            .await
            .unwrap();

        ctx.security_context
            .unwrap()
            .exact_paths_for(ontology::InternalVisibility::Project, 0)
            .len()
    }

    #[tokio::test]
    async fn exact_grants_reach_row_queries_only() {
        let traversal = "MATCH (p:Project) RETURN p.id LIMIT 5";
        let aggregation = "MATCH (p:Project) RETURN count(p) AS total";

        assert_eq!(exact_project_paths(Some(traversal)).await, 1);
        assert_eq!(exact_project_paths(Some(aggregation)).await, 0);
        assert_eq!(exact_project_paths(None).await, 0);
    }
}
