use std::collections::HashMap;

use ontology::constants::{
    DEFAULT_PRIMARY_KEY, DELETED_COLUMN, TRAVERSAL_PATH_COLUMN, VERSION_COLUMN,
};
use ontology::{
    EtlScope, Extract, ExtractQuery, NodeEntity, NodeRefKind, Ontology, Pipeline, Transform,
};
use orbit_migrations::version::{SCHEMA_VERSION, prefixed_table_name};
use orbit_utils::strings::quote_ident;

use super::extract::{ClickHouseExtractDeclaration, ExtractSpec, compile_extract_spec};
use super::transform;
use super::{LastIndexedRowLookup, Plan, Plans, TransformDeclaration, TransformSpec};

pub(in crate::modules::sdlc) struct Sizing<'a> {
    pub global_batch_size: u64,
    pub namespaced_batch_size: u64,
    pub overrides: &'a HashMap<String, u64>,
}

impl Sizing<'_> {
    fn resolve(&self, name: &str, scope: EtlScope) -> u64 {
        let default = match scope {
            EtlScope::Global => self.global_batch_size,
            EtlScope::Namespaced => self.namespaced_batch_size,
        };
        self.overrides.get(name).copied().unwrap_or(default)
    }
}

#[derive(Debug, thiserror::Error)]
pub(in crate::modules::sdlc) enum PlanError {
    #[error(transparent)]
    Ontology(#[from] ontology::OntologyError),
    #[error(
        "duplicate plan name '{0}': plan names are handler names and checkpoint keys and must be unique"
    )]
    DuplicateName(String),
    #[error("malformed extract template: {0}")]
    MalformedTemplate(String),
    #[error("edge '{relationship_kind}' pipeline '{pipeline}' has an unexpected transform shape")]
    UnexpectedTransform {
        relationship_kind: String,
        pipeline: String,
    },
    #[error(
        "derived entity pipeline '{0}' declares a datafusion transform; the plan builder only implements Rust transforms for derived pipelines"
    )]
    UnsupportedDerivedTransform(String),
    #[error(
        "derived entity pipeline '{0}' must carry an authored .sql extract; its rows are neither node properties nor edge endpoints to generate a projection from"
    )]
    DerivedRequiresSql(String),
}

pub(in crate::modules::sdlc) fn build_plans(
    ontology: &Ontology,
    sizing: Sizing<'_>,
) -> Result<Plans, PlanError> {
    let mut plans = PlanSet::default();

    for node in ontology.nodes() {
        for pipeline in &node.pipelines {
            plans.insert(build_node_plan(node, pipeline, ontology, &sizing)?)?;
        }
    }

    for (relationship_kind, pipeline) in ontology.edge_etl_configs() {
        plans.insert(build_edge_plan(
            relationship_kind,
            pipeline,
            ontology,
            &sizing,
        )?)?;
    }

    for derived in ontology.derived_entities() {
        for pipeline in &derived.pipelines {
            plans.insert(build_derived_plan(pipeline, ontology, &sizing)?)?;
        }
    }

    Ok(plans.into_plans())
}

fn build_node_plan(
    node: &NodeEntity,
    pipeline: &Pipeline,
    ontology: &Ontology,
    sizing: &Sizing<'_>,
) -> Result<Plan, PlanError> {
    let extract_declaration = ClickHouseExtractDeclaration::from_node_pipeline(node, pipeline);
    let transform_declaration =
        TransformDeclaration::from_node_entity_and_edge_mappings(node, pipeline.transform.edges());
    let spec = compile_extract_spec(&extract_declaration)?;
    let transform = transform::compile_transform_spec(transform_declaration, ontology)?;

    Ok(assemble(
        pipeline,
        pipeline.name.clone(),
        spec,
        transform,
        sizing,
        last_indexed_row_lookup(node, pipeline),
    ))
}

fn last_indexed_row_lookup(node: &NodeEntity, pipeline: &Pipeline) -> Option<LastIndexedRowLookup> {
    if node.sort_key != [TRAVERSAL_PATH_COLUMN, DEFAULT_PRIMARY_KEY] {
        return None;
    }

    let Extract::ClickHouse(extract) = &pipeline.extract;
    let mut columns: Vec<String> = Vec::new();
    let mut projections = Vec::new();
    for source_column in edge_source_columns(pipeline) {
        let in_delete_row = source_column == DEFAULT_PRIMARY_KEY
            || extract.order_by.iter().any(|key| key == source_column);
        if in_delete_row || columns.iter().any(|seen| seen == source_column) {
            continue;
        }
        let Some(property) = node
            .fields
            .iter()
            .find(|field| field.column_name() == Some(source_column))
        else {
            continue;
        };
        projections.push(format!(
            "{} AS {}",
            quote_ident(&property.name),
            quote_ident(source_column)
        ));
        columns.push(source_column.to_string());
    }
    if columns.is_empty() {
        return None;
    }

    let table = prefixed_table_name(&node.destination_table, *SCHEMA_VERSION);
    let sql = format!(
        "SELECT {TRAVERSAL_PATH_COLUMN}, {DEFAULT_PRIMARY_KEY}, {projections} FROM {table} \
         WHERE {TRAVERSAL_PATH_COLUMN} IN {{paths:Array(String)}} \
         AND {DEFAULT_PRIMARY_KEY} IN {{ids:Array(Int64)}} \
         AND {DELETED_COLUMN} = false \
         ORDER BY {TRAVERSAL_PATH_COLUMN}, {DEFAULT_PRIMARY_KEY}, {VERSION_COLUMN} DESC \
         LIMIT 1 BY {TRAVERSAL_PATH_COLUMN}, {DEFAULT_PRIMARY_KEY}",
        projections = projections.join(", ")
    );
    Some(LastIndexedRowLookup { columns, sql })
}

fn edge_source_columns(pipeline: &Pipeline) -> impl Iterator<Item = &str> {
    pipeline.transform.edges().iter().flat_map(|edge| {
        [&edge.source, &edge.target]
            .into_iter()
            .flat_map(|endpoint| {
                let kind_column = match &endpoint.kind {
                    NodeRefKind::Literal(_) => None,
                    NodeRefKind::Derived { column, .. } => Some(column.as_str()),
                };
                std::iter::once(endpoint.field.as_str()).chain(kind_column)
            })
            .chain(edge.array_field.as_deref())
    })
}

fn build_edge_plan(
    relationship_kind: &str,
    pipeline: &Pipeline,
    ontology: &Ontology,
    sizing: &Sizing<'_>,
) -> Result<Plan, PlanError> {
    let Transform::DataFusion { edges } = &pipeline.transform else {
        return Err(PlanError::UnexpectedTransform {
            relationship_kind: relationship_kind.to_string(),
            pipeline: pipeline.name.clone(),
        });
    };

    let [mapping] = edges.as_slice() else {
        return Err(PlanError::UnexpectedTransform {
            relationship_kind: relationship_kind.to_string(),
            pipeline: pipeline.name.clone(),
        });
    };
    let transform_declaration = TransformDeclaration::Edge {
        relationship_kind: relationship_kind.to_string(),
        mapping: Box::new(mapping.clone()),
        scope: pipeline.scope,
    };

    let extract_declaration = ClickHouseExtractDeclaration::from_edge_pipeline(pipeline);
    let spec = compile_extract_spec(&extract_declaration)?;
    let transform = transform::compile_transform_spec(transform_declaration, ontology)?;

    Ok(assemble(
        pipeline,
        relationship_kind.to_string(),
        spec,
        transform,
        sizing,
        None,
    ))
}

fn build_derived_plan(
    pipeline: &Pipeline,
    ontology: &Ontology,
    sizing: &Sizing<'_>,
) -> Result<Plan, PlanError> {
    let Transform::Rust(name) = &pipeline.transform else {
        return Err(PlanError::UnsupportedDerivedTransform(
            pipeline.name.clone(),
        ));
    };
    let Extract::ClickHouse(extract) = &pipeline.extract;
    let ExtractQuery::Sql(_) = &extract.query else {
        return Err(PlanError::DerivedRequiresSql(pipeline.name.clone()));
    };
    let extract_declaration = ClickHouseExtractDeclaration::from_derived_pipeline(pipeline);
    let spec = compile_extract_spec(&extract_declaration)?;

    let transform_declaration = TransformDeclaration::Rust(name.clone());
    let transform = transform::compile_transform_spec(transform_declaration, ontology)?;

    Ok(assemble(
        pipeline,
        pipeline.name.clone(),
        spec,
        transform,
        sizing,
        None,
    ))
}

fn assemble(
    pipeline: &Pipeline,
    target: String,
    spec: ExtractSpec,
    transform: TransformSpec,
    sizing: &Sizing<'_>,
    last_indexed_row_lookup: Option<LastIndexedRowLookup>,
) -> Plan {
    let Extract::ClickHouse(extract) = &pipeline.extract;
    Plan {
        name: pipeline.name.clone(),
        target,
        scope: pipeline.scope,
        extract_template: spec.template,
        watermark_column: spec.watermark,
        deleted_column: spec.deleted,
        sort_key: extract.order_by.clone(),
        batch_size: sizing.resolve(&pipeline.name, pipeline.scope),
        transform,
        last_indexed_row_lookup,
    }
}

#[derive(Default)]
struct PlanSet {
    global: Vec<Plan>,
    namespaced: Vec<Plan>,
    seen: std::collections::HashSet<String>,
}

impl PlanSet {
    fn insert(&mut self, plan: Plan) -> Result<(), PlanError> {
        if !self.seen.insert(plan.name.clone()) {
            return Err(PlanError::DuplicateName(plan.name));
        }
        match plan.scope {
            EtlScope::Global => self.global.push(plan),
            EtlScope::Namespaced => self.namespaced.push(plan),
        }
        Ok(())
    }

    fn into_plans(self) -> Plans {
        Plans {
            global: self.global,
            namespaced: self.namespaced,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::Checkpoint;
    use crate::modules::sdlc::plan::{
        Cursor, CursorFilter, Plan, TransformSpec, TraversalPathFilter, WatermarkFilter,
    };
    use chrono::Utc;
    use orbit_migrations::version::{SCHEMA_VERSION, prefixed_table_name};
    use orbit_utils::traversal_path::TraversalPath;

    fn test_ontology() -> Ontology {
        Ontology::load_embedded().expect("should load ontology")
    }

    #[test]
    fn accepts_split_relationship_routes() {
        let ontology = Ontology::load_embedded_with_overlay(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/seeds/overlays/variant_routes"
        ))
        .unwrap();
        let result = build_plans(
            &ontology,
            Sizing {
                global_batch_size: 100,
                namespaced_batch_size: 100,
                overrides: &HashMap::new(),
            },
        );
        assert!(result.is_ok());
    }

    fn plans(ontology: &Ontology, batch_size: u64) -> Plans {
        build_plans(
            ontology,
            Sizing {
                global_batch_size: batch_size,
                namespaced_batch_size: batch_size,
                overrides: &HashMap::new(),
            },
        )
        .expect("plans should build")
    }

    #[test]
    fn node_plans_read_the_edge_columns_of_a_deleted_row_from_its_last_indexed_row() {
        let plans = plans(&test_ontology(), 100);
        let job = plans
            .namespaced
            .iter()
            .find(|plan| plan.name == "Job")
            .expect("Job plan");
        let lookup = job
            .last_indexed_row_lookup
            .as_ref()
            .expect("Job edges read stored columns");

        assert_eq!(
            lookup.columns,
            [
                "project_id",
                "stage_id",
                "user_id",
                "commit_id",
                "runner_id",
                "upstream_pipeline_id",
                "auto_canceled_by_id"
            ]
        );
        assert!(
            lookup.sql.contains(r#""pipeline_id" AS "commit_id""#),
            "sql: {}",
            lookup.sql
        );
        assert!(
            lookup
                .sql
                .contains(&prefixed_table_name("gl_job", *SCHEMA_VERSION)),
            "sql: {}",
            lookup.sql
        );

        let commit = plans
            .namespaced
            .iter()
            .find(|plan| plan.name == "Commit")
            .expect("Commit plan");
        assert!(
            commit.last_indexed_row_lookup.is_none(),
            "a node keyed by more than traversal_path and id has no lookup"
        );

        let note = plans
            .namespaced
            .iter()
            .find(|plan| plan.name == "Note")
            .and_then(|plan| plan.last_indexed_row_lookup.as_ref())
            .expect("Note edges read stored columns");
        assert_eq!(
            note.columns,
            ["author_id", "project_id"],
            "noteable_type and noteable_id are in the source key, so a delete row has them"
        );

        let diff_file = plans
            .namespaced
            .iter()
            .find(|plan| plan.name == "MergeRequestDiffFile")
            .expect("MergeRequestDiffFile plan");
        assert!(
            diff_file.last_indexed_row_lookup.is_none(),
            "every edge column of a diff file is in its source key"
        );
    }

    fn normalize(sql: &str) -> String {
        sql.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    fn render_namespaced(plan: &Plan, path: &TraversalPath) -> String {
        plan.prepare()
            .with(WatermarkFilter {
                column: &plan.watermark_column,
                floor: Some(Utc::now()),
                current: Utc::now(),
            })
            .with(TraversalPathFilter { path })
            .to_sql()
            .expect("renders extract SQL")
    }

    fn render_global(plan: &Plan) -> String {
        plan.prepare()
            .with(WatermarkFilter {
                column: &plan.watermark_column,
                floor: Some(Utc::now()),
                current: Utc::now(),
            })
            .to_sql()
            .expect("renders extract SQL")
    }

    #[test]
    fn build_plans_partitions_by_scope() {
        let plans = plans(&test_ontology(), 1_000_000);
        let global: Vec<_> = plans.global.iter().map(|p| p.name.as_str()).collect();
        let namespaced: Vec<_> = plans.namespaced.iter().map(|p| p.name.as_str()).collect();
        assert!(global.contains(&"User"));
        assert!(namespaced.contains(&"Group"));
        assert!(namespaced.contains(&"Project"));
    }

    #[test]
    fn changing_transform_fields_does_not_change_extract_compilation() {
        let ontology = test_ontology();
        let (_, pipeline) = ontology
            .edge_etl_configs()
            .find(|(_, pipeline)| pipeline.name == "APPROVED_siphon_approvals_MergeRequest")
            .expect("APPROVED pipeline");
        let original_declaration = ClickHouseExtractDeclaration::from_edge_pipeline(pipeline);
        let original_extract =
            compile_extract_spec(&original_declaration).expect("original extract");

        let mut changed_pipeline = pipeline.clone();
        let Transform::DataFusion { edges } = &mut changed_pipeline.transform else {
            panic!("APPROVED should use datafusion");
        };
        edges[0].source.field = "different_user_id".to_string();
        let changed_declaration =
            ClickHouseExtractDeclaration::from_edge_pipeline(&changed_pipeline);
        let changed_extract = compile_extract_spec(&changed_declaration).expect("changed extract");

        assert_eq!(
            original_extract.template.as_str(),
            changed_extract.template.as_str()
        );
    }

    #[test]
    fn changing_extract_fields_does_not_change_transform_compilation() {
        let ontology = test_ontology();
        let (relationship_kind, pipeline) = ontology
            .edge_etl_configs()
            .find(|(_, pipeline)| pipeline.name == "APPROVED_siphon_approvals_MergeRequest")
            .expect("APPROVED pipeline");
        let overrides = HashMap::new();
        let sizing = Sizing {
            global_batch_size: 1_000_000,
            namespaced_batch_size: 1_000_000,
            overrides: &overrides,
        };
        let original_plan = build_edge_plan(relationship_kind, pipeline, &ontology, &sizing)
            .expect("original plan");

        let mut changed_pipeline = pipeline.clone();
        let Extract::ClickHouse(extract) = &mut changed_pipeline.extract;
        extract.fields.push("unused_source_field".to_string());
        let changed_plan =
            build_edge_plan(relationship_kind, &changed_pipeline, &ontology, &sizing)
                .expect("changed plan");

        let TransformSpec::DataFusion(original_transforms) = original_plan.transform else {
            panic!("APPROVED should use datafusion");
        };
        let TransformSpec::DataFusion(changed_transforms) = changed_plan.transform else {
            panic!("APPROVED should use datafusion");
        };
        assert_eq!(original_transforms.len(), changed_transforms.len());
        for (original, changed) in original_transforms.iter().zip(&changed_transforms) {
            assert_eq!(original.sql, changed.sql);
            assert_eq!(original.destination_table, changed.destination_table);
            assert_eq!(original.dict_encode_columns, changed.dict_encode_columns);
        }
    }

    #[test]
    fn batch_size_override_applies_to_named_pipeline() {
        let ontology = test_ontology();
        let overrides = HashMap::from([("WorkItem".to_string(), 50_000u64)]);
        let built = build_plans(
            &ontology,
            Sizing {
                global_batch_size: 1_000_000,
                namespaced_batch_size: 1_000_000,
                overrides: &overrides,
            },
        )
        .expect("plans should build");

        let work_item = built
            .namespaced
            .iter()
            .find(|p| p.name == "WorkItem")
            .expect("WorkItem plan should exist");
        assert_eq!(work_item.batch_size, 50_000);

        let group = built
            .namespaced
            .iter()
            .find(|p| p.name == "Group")
            .expect("Group plan should exist");
        assert_eq!(group.batch_size, 1_000_000);
    }

    #[test]
    fn embedded_ontology_yields_unique_plan_names() {
        let _ = plans(&test_ontology(), 1000);
    }

    #[test]
    fn duplicate_plan_name_is_rejected() {
        let mut set = PlanSet::default();
        let plan = |name: &str| {
            Plan {
            name: name.to_string(),
            target: name.to_string(),
            scope: EtlScope::Namespaced,
            extract_template: crate::modules::sdlc::plan::ExtractTemplate::new(
                "SELECT x AS _version, y AS _deleted FROM t WHERE 1=1 {{filters}} LIMIT {{batch_size}}"
                    .to_string(),
            )
            .unwrap(),
            watermark_column: String::new(),
            deleted_column: String::new(),
            sort_key: vec![],
            batch_size: 1,
            transform: TransformSpec::DataFusion(vec![]),
            last_indexed_row_lookup: None,
        }
        };
        set.insert(plan("dup")).expect("first insert");
        let err = set.insert(plan("dup")).expect_err("collision should fail");
        assert!(matches!(err, PlanError::DuplicateName(name) if name == "dup"));
    }

    #[test]
    fn node_plan_includes_fk_edge_transforms() {
        let ontology = test_ontology();
        let built = plans(&ontology, 1_000_000);

        let note = built.namespaced.iter().find(|p| p.name == "Note").unwrap();
        let TransformSpec::DataFusion(transforms) = &note.transform else {
            panic!("Note should be a datafusion transform");
        };
        assert!(transforms.len() >= 2);
        assert_eq!(
            transforms[0].destination_table,
            prefixed_table_name("gl_note", *SCHEMA_VERSION),
        );
        assert_eq!(
            transforms[1].destination_table,
            prefixed_table_name(ontology.edge_table(), *SCHEMA_VERSION),
        );
    }

    #[test]
    fn note_has_note_edge_transform_applies_type_mapping() {
        let built = plans(&test_ontology(), 1_000_000);
        let note = built.namespaced.iter().find(|p| p.name == "Note").unwrap();
        let TransformSpec::DataFusion(transforms) = &note.transform else {
            panic!("Note should be a datafusion transform");
        };
        let sql = transforms
            .iter()
            .map(|t| t.sql.clone())
            .find(|sql| sql.contains("'HAS_NOTE' AS relationship_kind"))
            .expect("HAS_NOTE transform on Note plan");

        assert!(
            sql.contains(r#"WHEN "noteable_type" = 'Issue' THEN 'WorkItem'"#),
            "sql: {sql}"
        );
        assert!(
            sql.contains(r#"WHEN "noteable_type" = 'Epic' THEN 'WorkItem'"#),
            "sql: {sql}"
        );
        assert!(sql.contains("'MergeRequest'"), "sql: {sql}");
        assert!(sql.contains("'Vulnerability'"), "sql: {sql}");
    }

    #[test]
    fn milestone_and_work_item_date_columns_are_clamped() {
        let built = plans(&test_ontology(), 1000);
        for name in ["WorkItem", "Milestone"] {
            let plan = built.namespaced.iter().find(|p| p.name == name).unwrap();
            let sql = plan.extract_template.as_str();
            for col in ["due_date", "start_date"] {
                assert!(
                    sql.contains(&format!(
                        "if({col} >= toDate('1900-01-01') AND {col} <= toDate('2299-12-31'), {col}, NULL) AS {col}"
                    )),
                    "{name}.{col} must be date-clamped: {sql}"
                );
            }
        }
    }

    #[test]
    fn has_label_standalone_plan_keeps_raw_type_mapping_keys() {
        let built = plans(&test_ontology(), 1_000_000);
        let plan = built
            .namespaced
            .iter()
            .find(|p| p.name == "HAS_LABEL_siphon_label_links_Label")
            .expect("HAS_LABEL standalone plan");
        let TransformSpec::DataFusion(transforms) = &plan.transform else {
            panic!("HAS_LABEL should be datafusion");
        };
        let sql = &transforms[0].sql;
        assert!(
            sql.contains(r#""target_type" IN ("#) && sql.contains("'Issue'"),
            "filter must include the raw Rails value that maps to WorkItem: {sql}"
        );
        assert!(
            sql.contains("'MergeRequest'"),
            "filter must keep the ontology-native MergeRequest value: {sql}"
        );
    }

    #[test]
    fn reopened_standalone_plans_carry_state_filter_for_both_issuable_sides() {
        const REOPENED_STATE: i64 = 5;

        let built = plans(&test_ontology(), 1000);
        let reopened: Vec<&Plan> = built
            .namespaced
            .iter()
            .filter(|p| p.name.starts_with("REOPENED_siphon_resource_state_events"))
            .collect();
        assert_eq!(
            reopened.len(),
            2,
            "REOPENED has an MR-side and a WorkItem-side ETL"
        );

        let expected = format!("state = {REOPENED_STATE}");
        for plan in &reopened {
            assert!(
                plan.extract_template.as_str().contains(&expected),
                "{}: {}",
                plan.name,
                plan.extract_template.as_str()
            );
        }
        assert!(reopened.iter().any(|p| p.name.ends_with("_MergeRequest")));
        assert!(reopened.iter().any(|p| p.name.ends_with("_WorkItem")));
    }

    #[test]
    fn standalone_edge_extract_sql_with_lookups() {
        let built = plans(&test_ontology(), 1_000_000);
        let plan = built
            .namespaced
            .iter()
            .find(|p| {
                render_namespaced(p, &TraversalPath::new_unchecked("1/2/"))
                    .contains("siphon_issue_assignees")
            })
            .expect("siphon_issue_assignees plan");

        let sql = render_namespaced(plan, &TraversalPath::new_unchecked("1/2/"));
        let normalized = normalize(&sql);
        assert!(normalized.contains("WITH _batch AS ("), "sql: {sql}");
        assert!(normalized.contains("_e0 AS ("), "sql: {sql}");
        assert!(normalized.contains("FROM _batch"), "sql: {sql}");
        assert!(normalized.contains("LEFT JOIN _e0"), "sql: {sql}");
        assert!(
            normalized.contains("_siphon_replicated_at AS _version"),
            "sql: {sql}"
        );
        assert!(
            normalized.contains("argMax(user_type, _siphon_replicated_at)"),
            "sql: {sql}"
        );
        assert!(!normalized.contains("argMax(user_type, _siphon_watermark)"));
        assert!(normalized.contains("GROUP BY id"), "sql: {sql}");
        assert!(
            normalized.contains("_e0.user_type AS user_user_type"),
            "sql: {sql}"
        );
        assert!(!normalized.contains("AS _e0_user_type"), "sql: {sql}");
        assert!(
            normalized.contains("id IN (SELECT DISTINCT user_id FROM _batch)"),
            "sql: {sql}"
        );

        let e0_body = normalized
            .split("_e0 AS (")
            .nth(1)
            .and_then(|s| s.split(')').next())
            .unwrap_or("");
        assert!(
            !e0_body.contains("traversal_path"),
            "User is a global node with no traversal_path column, so _e0 must not prune: {e0_body}"
        );
        let triggers = built
            .namespaced
            .iter()
            .find(|p| p.name == "TRIGGERS_PIPELINE_siphon_ci_sources_pipelines_Pipeline")
            .expect("TRIGGERS_PIPELINE plan");
        let triggers_sql = normalize(&render_namespaced(
            triggers,
            &TraversalPath::new_unchecked("1/2/"),
        ));
        assert!(
            triggers_sql.contains(
                "source_job_id FROM _batch) AND startsWith(traversal_path, {traversal_path:String})"
            ),
            "sql: {triggers_sql}"
        );

        let TransformSpec::DataFusion(transforms) = &plan.transform else {
            panic!("edge should be datafusion");
        };
        assert!(
            transforms[0].sql.contains("target_tags"),
            "transform should produce target_tags"
        );
    }

    #[test]
    fn self_edge_enrich_derives_distinct_aliases_from_endpoint_fields() {
        let built = plans(&test_ontology(), 1_000_000);
        let plan = built
            .namespaced
            .iter()
            .find(|p| p.name == "CHILD_OF_siphon_ci_sources_pipelines_Pipeline")
            .expect("CHILD_OF plan");

        let normalized = normalize(&render_namespaced(
            plan,
            &TraversalPath::new_unchecked("1/2/"),
        ));
        assert!(
            normalized.contains("_e0.source AS pipeline_source"),
            "sql: {normalized}"
        );
        assert!(
            normalized.contains("_e1.source AS source_pipeline_source"),
            "sql: {normalized}"
        );
        assert!(
            normalized.contains("_e0.tag AS pipeline_tag"),
            "sql: {normalized}"
        );
    }

    #[test]
    fn system_note_extract_bounds_metadata_join_to_page() {
        let built = plans(&test_ontology(), 10_000);
        let plan = built
            .namespaced
            .iter()
            .find(|p| p.name == "SystemNote")
            .expect("SystemNote plan");

        let sql = render_namespaced(plan, &TraversalPath::new_unchecked("1/2/"));
        let normalized = normalize(&sql);

        assert!(normalized.contains("WITH _batch AS ("), "sql: {sql}");
        assert!(normalized.contains("LIMIT 10000"), "sql: {sql}");

        // Bare siphon_notes scan, not the INNER JOIN that caused FillingRightJoinSide OOM.
        let batch_body = normalized
            .split("WITH _batch AS (")
            .nth(1)
            .and_then(|s| s.split("), _e0 AS (").next())
            .unwrap_or("");
        assert!(
            batch_body.contains("FROM siphon_notes"),
            "batch body: {batch_body}"
        );
        assert!(
            !batch_body.contains("siphon_system_note_metadata"),
            "_batch must not join the metadata table: {batch_body}"
        );
        assert!(
            normalized.contains("note_id IN (SELECT DISTINCT id FROM _batch)"),
            "sql: {sql}"
        );
        assert!(
            normalized.contains("LEFT JOIN _e0 ON _batch.id = _e0.id"),
            "sql: {sql}"
        );
        assert!(normalized.contains("_e0.action AS action"), "sql: {sql}");
        assert!(
            normalized.contains("FROM siphon_system_note_metadata"),
            "sql: {sql}"
        );
        assert!(
            normalized.contains("note_id IN (SELECT DISTINCT id FROM _batch) AND startsWith(traversal_path, {traversal_path:String}) GROUP BY note_id HAVING argMax(_siphon_deleted, _siphon_replicated_at) = false"),
            "sql: {sql}"
        );
    }

    #[test]
    fn cursor_filter_renders_dnf_in_extract_sql() {
        let built = plans(&test_ontology(), 1000);
        let user = built.global.iter().find(|p| p.name == "User").unwrap();
        let mut checkpoint = Checkpoint::new(Utc::now());
        checkpoint.record_page(Utc::now(), None, vec!["42".to_string()]);
        let cursor = Cursor::from_checkpoint(&checkpoint);
        let sql = user
            .prepare()
            .with(WatermarkFilter {
                column: &user.watermark_column,
                floor: Some(Utc::now()),
                current: Utc::now(),
            })
            .with(CursorFilter {
                sort_key: &user.sort_key,
                values: cursor.values(),
            })
            .to_sql()
            .expect("renders extract SQL");
        assert!(sql.contains("(id > '42')"), "sql: {sql}");
        assert!(
            sql.contains("_siphon_watermark > {last_watermark:String}"),
            "sql: {sql}"
        );
    }

    #[test]
    fn every_plan_renders_valid_sql() {
        let built = plans(&test_ontology(), 1_000_000);
        let cases = built
            .global
            .iter()
            .map(|p| (p, EtlScope::Global))
            .chain(built.namespaced.iter().map(|p| (p, EtlScope::Namespaced)));

        let mut count = 0;
        for (plan, scope) in cases {
            count += 1;
            let sql = match scope {
                EtlScope::Global => render_global(plan),
                EtlScope::Namespaced => {
                    render_namespaced(plan, &TraversalPath::new_unchecked("1/2/"))
                }
            };
            let name = &plan.name;
            assert!(
                !sql.contains("{{filters}}"),
                "{name}: unresolved filters: {sql}"
            );
            assert!(
                !sql.contains("{{batch_size}}"),
                "{name}: unresolved batch_size: {sql}"
            );
            assert!(!sql.contains("WHERE WHERE"), "{name}: double-WHERE: {sql}");
            assert!(!sql.contains("AND AND"), "{name}: double-AND: {sql}");
            assert!(sql.contains("_version"), "{name}: missing _version: {sql}");
            assert!(
                sql.contains("_siphon_replicated_at"),
                "{name}: missing state version: {sql}"
            );
            assert!(sql.contains("_deleted"), "{name}: missing _deleted: {sql}");
            assert!(
                sql.contains("> {last_watermark:String}"),
                "{name}: missing watermark lower bound: {sql}"
            );
            assert!(
                sql.contains("<= {watermark:String}"),
                "{name}: missing watermark upper bound: {sql}"
            );
            if scope == EtlScope::Namespaced {
                assert!(
                    sql.contains("startsWith"),
                    "{name}: missing traversal filter: {sql}"
                );
            } else {
                assert!(
                    !sql.contains("traversal_path"),
                    "{name}: global plan references traversal_path: {sql}"
                );
            }
        }
        assert!(count > 0, "ontology produced no plans");
    }

    #[test]
    fn every_extract_orders_its_outermost_select() {
        let plans = plans(&test_ontology(), 1_000_000);
        for plan in plans.global.iter().chain(plans.namespaced.iter()) {
            let sql = plan.extract_template.as_str();
            let last_from = sql.rfind("FROM ").expect("extract has a FROM");
            let last_order_by = sql.rfind("ORDER BY").unwrap_or(0);
            assert!(
                last_order_by > last_from,
                "{}: outermost SELECT has no ORDER BY",
                plan.name
            );
        }
    }
}
