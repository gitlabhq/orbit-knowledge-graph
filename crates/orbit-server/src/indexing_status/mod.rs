mod checkpoints;
mod domains;
mod phase;
mod projects;
mod response;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use clickhouse_client::ArrowClickHouseClient;
use ontology::EtlScope;
use ontology::pipelines::PipelineDescriptor;
use orbit_log_fields::warn;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::SecurityContext;

pub use self::domains::{DomainStatus, EntityStatus};
pub use self::phase::Phase;
pub use self::projects::ProjectCoverage;
pub use self::response::{build_indexing_status_response, format_timestamp};

use self::checkpoints::PlanCheckpoints;
use self::phase::combine_phases;
use self::projects::PROJECT_NODE;
use crate::active_schema::SchemaSnapshot;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeStatus {
    pub scope: TraversalPath,
    pub phase: Phase,
    pub sdlc_phase: Phase,
    pub code_phase: Option<Phase>,
    pub last_completed_at: Option<DateTime<Utc>>,
    pub projects: ProjectCoverage,
    pub domains: Vec<DomainStatus>,
}

pub struct IndexingStatusService {
    client: Arc<ArrowClickHouseClient>,
    root_namespace_allowlist: Vec<i64>,
}

impl IndexingStatusService {
    pub fn new(client: Arc<ArrowClickHouseClient>) -> Self {
        Self {
            client,
            root_namespace_allowlist: Vec::new(),
        }
    }

    pub fn with_root_namespace_allowlist(mut self, root_namespace_allowlist: Vec<i64>) -> Self {
        self.root_namespace_allowlist = root_namespace_allowlist;
        self
    }

    fn is_excluded(&self, scope: &TraversalPath) -> bool {
        !self.root_namespace_allowlist.is_empty()
            && !scope
                .top_level_namespace_id()
                .is_some_and(|root| self.root_namespace_allowlist.contains(&root))
    }

    pub async fn read_scope_statuses(
        &self,
        schema: &SchemaSnapshot,
        scopes: &[TraversalPath],
        security_context: &SecurityContext,
    ) -> Vec<ScopeStatus> {
        if scopes.is_empty() {
            return Vec::new();
        }

        let plans: Vec<PipelineDescriptor> = schema
            .ontology
            .pipeline_descriptors()
            .into_iter()
            .filter(|plan| plan.scope == EtlScope::Namespaced)
            .collect();
        let indexed_scopes: Vec<TraversalPath> = scopes
            .iter()
            .filter(|scope| !self.is_excluded(scope))
            .cloned()
            .collect();
        if indexed_scopes.is_empty() {
            return scopes
                .iter()
                .map(|scope| build_excluded_scope_status(schema, &plans, scope))
                .collect();
        }
        let visible_roots = visible_root_namespaces(security_context);
        let mut roots: Vec<i64> = indexed_scopes
            .iter()
            .filter_map(TraversalPath::top_level_namespace_id)
            .filter(|root| {
                visible_roots
                    .as_ref()
                    .is_none_or(|roots| roots.contains(root))
            })
            .collect();
        roots.sort_unstable();
        roots.dedup();

        let (checkpoints, coverage) = tokio::join!(
            checkpoints::read_plan_checkpoints(&self.client, schema, &roots),
            projects::read_project_coverage(
                &self.client,
                schema,
                &indexed_scopes,
                security_context
            ),
        );
        let checkpoints = checkpoints
            .inspect_err(|error| {
                warn!(
                    safe(ERROR_TYPE) = "clickhouse_query",
                    expanded(ERROR_MESSAGE) = %error,
                    "Indexing status could not read plan checkpoints"
                )
            })
            .unwrap_or_default();
        let coverage = coverage
            .inspect_err(|error| {
                warn!(
                    safe(ERROR_TYPE) = "clickhouse_query",
                    expanded(ERROR_MESSAGE) = %error,
                    "Indexing status could not read project coverage"
                )
            })
            .ok();

        let now = Utc::now();

        scopes
            .iter()
            .map(|scope| {
                if self.is_excluded(scope) {
                    build_excluded_scope_status(schema, &plans, scope)
                } else {
                    build_scope_status(schema, &plans, scope, &checkpoints, coverage.as_ref(), now)
                }
            })
            .collect()
    }
}

fn build_excluded_scope_status(
    schema: &SchemaSnapshot,
    plans: &[PipelineDescriptor],
    scope: &TraversalPath,
) -> ScopeStatus {
    let plan_phases: Vec<(&PipelineDescriptor, Phase)> =
        plans.iter().map(|plan| (plan, Phase::Excluded)).collect();
    ScopeStatus {
        scope: scope.clone(),
        phase: Phase::Excluded,
        sdlc_phase: Phase::Excluded,
        code_phase: Some(Phase::Excluded),
        last_completed_at: None,
        projects: ProjectCoverage::default(),
        domains: domains::get_domain_statuses(
            &schema.ontology,
            &plan_phases,
            &[],
            Some(Phase::Excluded),
        ),
    }
}

fn visible_root_namespaces(security_context: &SecurityContext) -> Option<HashSet<i64>> {
    if security_context.admin {
        return None;
    }
    Some(
        security_context
            .traversal_paths
            .iter()
            .filter_map(|granted| granted.path.top_level_namespace_id())
            .collect(),
    )
}

fn build_scope_status(
    schema: &SchemaSnapshot,
    plans: &[PipelineDescriptor],
    scope: &TraversalPath,
    checkpoints: &HashMap<i64, PlanCheckpoints>,
    coverage: Option<&HashMap<String, ProjectCoverage>>,
    now: DateTime<Utc>,
) -> ScopeStatus {
    let root_checkpoints = scope
        .top_level_namespace_id()
        .and_then(|root| checkpoints.get(&root));

    let (source_unavailable, plans): (Vec<&PipelineDescriptor>, Vec<&PipelineDescriptor>) =
        plans.iter().partition(|plan| {
            root_checkpoints.is_some_and(|by_plan| by_plan.is_source_unavailable(&plan.name))
        });
    let plan_phases: Vec<(&PipelineDescriptor, Phase)> = plans
        .iter()
        .map(|plan| {
            let phase = root_checkpoints
                .map(|by_plan| by_plan.get_plan_phase(&plan.name, now))
                .unwrap_or(Phase::Unknown);
            (*plan, phase)
        })
        .collect();
    let last_completed_at =
        root_checkpoints.and_then(|by_plan| by_plan.get_last_completed_at(&plans));

    let project_list_phase = combine_phases(
        plan_phases
            .iter()
            .filter(|(plan, _)| plan.entity == PROJECT_NODE)
            .map(|(_, phase)| *phase),
    )
    .unwrap_or(Phase::Unknown);
    let projects =
        coverage.map(|by_scope| by_scope.get(scope.as_str()).copied().unwrap_or_default());
    let code_phase = match projects {
        Some(projects) => projects.get_code_phase(project_list_phase),
        None => Some(Phase::Unknown),
    };

    let domains = domains::get_domain_statuses(
        &schema.ontology,
        &plan_phases,
        &source_unavailable,
        code_phase,
    );
    let phase = combine_phases(domains.iter().map(|domain| domain.phase)).unwrap_or(Phase::Unknown);
    let sdlc_phase =
        combine_phases(plan_phases.iter().map(|(_, phase)| *phase)).unwrap_or(Phase::Unknown);

    ScopeStatus {
        scope: scope.clone(),
        phase,
        sdlc_phase,
        code_phase,
        last_completed_at,
        projects: projects.unwrap_or_default(),
        domains,
    }
}
