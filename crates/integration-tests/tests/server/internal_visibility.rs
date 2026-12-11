use std::sync::Arc;

use clickhouse_client::FromArrowColumn;
use indexer::schema::version::{SCHEMA_VERSION, ensure_version_table, mark_version_active};
use integration_testkit::{GRAPH_SCHEMA_SQL, TestContext, t};
use orbit_migrations::internal_visibility::{
    ensure_enabled_namespaces_table, ensure_path_visibility_dictionary, path_visibility_dict_name,
};
use orbit_migrations::schema::DictionaryCredentials;
use orbit_server::active_schema::{ActiveSchema, probe_path_visibility_dict};
use orbit_server::indexing_status::{IndexingStatusService, Phase};
use orbit_server::item_counts::ItemCountService;
use orbit_server_config::DeploymentKind;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::{AuthorizedPath, Frontend, Realm, SecurityContext, compile};

fn dictionary_credentials(ctx: &TestContext) -> DictionaryCredentials {
    let config = &ctx.config;
    DictionaryCredentials {
        database: config.database.clone(),
        user: config.username.clone(),
        password: config.password.clone(),
    }
}

fn versioned_ontology() -> Arc<ontology::Ontology> {
    let prefix = orbit_migrations::version::table_prefix(*SCHEMA_VERSION);
    Arc::new(
        ontology::Ontology::load_embedded()
            .unwrap()
            .with_schema_version_prefix(&prefix),
    )
}

async fn execute_project_ids(
    ctx: &TestContext,
    ontology: &Arc<ontology::Ontology>,
    security_ctx: &SecurityContext,
) -> Vec<i64> {
    execute_ids(
        ctx,
        ontology,
        security_ctx,
        "MATCH (p:Project {archived: false}) RETURN p.id ORDER BY p.id ASC LIMIT 20",
        "p_id",
    )
    .await
}

async fn execute_ids(
    ctx: &TestContext,
    ontology: &Arc<ontology::Ontology>,
    security_ctx: &SecurityContext,
    gql: &str,
    column_name: &str,
) -> Vec<i64> {
    let compiled = compile(gql, Frontend::Gql, ontology, security_ctx).unwrap();
    let client = ctx.create_client();
    let mut query = client.query(&compiled.base.sql);
    for (name, param) in &compiled.base.params {
        query = query.param(name, param.value.clone());
    }
    let batches = query.fetch_arrow().await.unwrap();
    if batches.is_empty() {
        return Vec::new();
    }
    let schema = batches[0].schema();
    let col_idx = schema
        .index_of(column_name)
        .unwrap_or_else(|_| panic!("column {column_name} not found in schema {schema:?}"));
    i64::extract_column(&batches, col_idx).unwrap()
}

#[tokio::test]
async fn internal_visibility_end_to_end_queries_and_missing_dict_fallback() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();

    let ontology = versioned_ontology();
    ensure_enabled_namespaces_table(&client, &ontology)
        .await
        .unwrap();
    ensure_path_visibility_dictionary(
        &client,
        &ontology,
        &dictionary_credentials(&ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();

    let group_table = t("gl_group");
    let project_table = t("gl_project");
    let dict_name = path_visibility_dict_name(*SCHEMA_VERSION);

    ctx.execute(&format!(
        "INSERT INTO {group_table} (id, name, visibility_level, full_path, created_at, updated_at, traversal_path, _version, _deleted) VALUES \
         (100, 'internal-root', 'internal', 'internal-root', now(), now(), '1/100/', now64(6), false), \
         (200, 'private-root', 'private', 'private-root', now(), now(), '1/200/', now64(6), false), \
         (300, 'disabled-root', 'internal', 'disabled-root', now(), now(), '1/300/', now64(6), false), \
         (400, 'other-org-root', 'internal', 'other-org-root', now(), now(), '2/400/', now64(6), false)"
    ))
    .await;

    ctx.execute(&format!(
        "INSERT INTO {project_table} (id, name, visibility_level, full_path, created_at, updated_at, archived, last_activity_at, traversal_path, _version, _deleted) VALUES \
         (1001, 'internal-proj', 'internal', 'internal-root/p1', now(), now(), false, now(), '1/100/1001/', now64(6), false), \
         (1002, 'private-under-internal', 'private', 'internal-root/p2', now(), now(), false, now(), '1/100/1002/', now64(6), false), \
         (2001, 'private-root-proj', 'private', 'private-root/p1', now(), now(), false, now(), '1/200/2001/', now64(6), false), \
         (3001, 'disabled-root-proj', 'internal', 'disabled-root/p1', now(), now(), false, now(), '1/300/3001/', now64(6), false), \
         (4001, 'other-org-proj', 'internal', 'other-org-root/p1', now(), now(), false, now(), '2/400/4001/', now64(6), false)"
    ))
    .await;

    ctx.execute(
        "INSERT INTO enabled_namespaces (root_namespace_id, enabled) VALUES \
         (100, true), (200, true), (300, false), (400, true)",
    )
    .await;

    ctx.execute(&format!("SYSTEM RELOAD DICTIONARY {dict_name}"))
        .await;

    let zero_ctx = SecurityContext::new_with_roles(1, vec![])
        .unwrap()
        .with_realm(Some(Realm::SelfManaged))
        .with_internal_access(true);
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &zero_ctx).await,
        vec![1001]
    );

    let hybrid_ctx =
        SecurityContext::new_with_roles(1, vec![AuthorizedPath::new("1/100/1002/", 20)])
            .unwrap()
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(true);
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &hybrid_ctx).await,
        vec![1001, 1002]
    );

    let degraded_hybrid =
        SecurityContext::new_with_roles(1, vec![AuthorizedPath::new("1/100/1002/", 20)])
            .unwrap()
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(false);
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &degraded_hybrid).await,
        vec![1002]
    );

    let def_table = t("gl_definition");
    let code_edge_table = t("gl_code_edge");
    ctx.execute(&format!(
        "INSERT INTO {def_table} (id, project_id, branch, commit_sha, file_path, fqn, name, definition_type, start_line, end_line, start_byte, end_byte, start_char, end_char, traversal_path, _version, _deleted) VALUES \
         (10001, 1001, 'main', 'abc', 'src/a.rs', 'A#callee', 'callee', 'Method', 1, 2, 0, 0, 0, 0, '1/100/1001/', now64(6), false), \
         (10002, 1001, 'main', 'abc', 'src/b.rs', 'B#caller', 'caller', 'Method', 3, 4, 0, 0, 0, 0, '1/100/1001/', now64(6), false), \
         (20001, 1002, 'main', 'abc', 'src/a.rs', 'P#callee', 'callee', 'Method', 1, 2, 0, 0, 0, 0, '1/100/1002/', now64(6), false), \
         (20002, 1002, 'main', 'abc', 'src/b.rs', 'P#caller', 'caller', 'Method', 3, 4, 0, 0, 0, 0, '1/100/1002/', now64(6), false)"
    ))
    .await;
    ctx.execute(&format!(
        "INSERT INTO {code_edge_table} (source_id, source_kind, relationship_kind, target_id, target_kind, project_id, branch, source_tags, target_tags, traversal_path, _version, _deleted) VALUES \
         (10002, 'Definition', 'CALLS', 10001, 'Definition', 1001, 'main', ['definition_type:Method'], ['definition_type:Method'], '1/100/1001/', now64(6), false), \
         (20002, 'Definition', 'CALLS', 20001, 'Definition', 1002, 'main', ['definition_type:Method'], ['definition_type:Method'], '1/100/1002/', now64(6), false)"
    ))
    .await;

    let calls_gql = "MATCH (caller:Definition {definition_type: 'Method'})-[:CALLS]->(callee:Definition) RETURN caller.id ORDER BY caller.id ASC LIMIT 20";
    assert_eq!(
        execute_ids(&ctx, &ontology, &zero_ctx, calls_gql, "caller_id").await,
        vec![10002]
    );
    assert_eq!(
        execute_ids(&ctx, &ontology, &hybrid_ctx, calls_gql, "caller_id").await,
        vec![10002, 20002]
    );
}

#[tokio::test]
async fn path_visibility_dict_probe_handles_missing_broken_healthy_recovery_and_com() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    let version = *SCHEMA_VERSION;
    let dict_name = path_visibility_dict_name(version);

    assert!(
        !probe_path_visibility_dict(&client, version, DeploymentKind::SelfManaged).await,
        "missing dictionary must probe false"
    );

    ctx.execute(&format!(
        "CREATE DICTIONARY {dict_name} (traversal_path String, capability_mask Int64) \
         PRIMARY KEY traversal_path \
         SOURCE(CLICKHOUSE(USER '{}' QUERY 'SELECT traversal_path, capability_mask FROM nonexistent_source_table')) \
         LIFETIME(MIN 5 MAX 15) \
         LAYOUT(COMPLEX_KEY_HASHED())",
        ctx.config.username
    ))
    .await;
    assert!(
        !probe_path_visibility_dict(&client, version, DeploymentKind::SelfManaged).await,
        "broken unloadable dictionary must probe false"
    );

    ctx.execute(&format!("DROP DICTIONARY {dict_name}")).await;
    let ontology = versioned_ontology();
    ensure_enabled_namespaces_table(&client, &ontology)
        .await
        .unwrap();
    ensure_path_visibility_dictionary(&client, &ontology, &dictionary_credentials(&ctx), version)
        .await
        .unwrap();

    assert!(
        probe_path_visibility_dict(&client, version, DeploymentKind::SelfManaged).await,
        "healthy dictionary must probe true after recovery"
    );
    assert!(
        !probe_path_visibility_dict(&client, version, DeploymentKind::Com).await,
        "DeploymentKind::Com must skip probing and always return false"
    );
}

#[tokio::test]
async fn internal_visibility_status_and_counts_respect_visibility_and_subgroup_membership() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();

    let ontology = versioned_ontology();
    ensure_enabled_namespaces_table(&client, &ontology)
        .await
        .unwrap();
    ensure_path_visibility_dictionary(
        &client,
        &ontology,
        &dictionary_credentials(&ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();

    let group_table = t("gl_group");
    let project_table = t("gl_project");
    let checkpoint_table = t("checkpoint");
    let dict_name = path_visibility_dict_name(*SCHEMA_VERSION);

    ctx.execute(&format!(
        "INSERT INTO {group_table} (id, name, visibility_level, full_path, created_at, updated_at, traversal_path, _version, _deleted) VALUES \
         (100, 'internal-root', 'internal', 'internal-root', now(), now(), '1/100/', now64(6), false), \
         (200, 'private-root', 'private', 'private-root', now(), now(), '1/200/', now64(6), false)"
    ))
    .await;

    ctx.execute(&format!(
        "INSERT INTO {project_table} (id, name, visibility_level, full_path, created_at, updated_at, archived, last_activity_at, traversal_path, _version, _deleted) VALUES \
         (1001, 'internal-proj', 'internal', 'internal-root/p1', now(), now(), false, now(), '1/100/1001/', now64(6), false), \
         (1002, 'private-under-internal', 'private', 'internal-root/p2', now(), now(), false, now(), '1/100/1002/', now64(6), false), \
         (2001, 'private-root-proj', 'private', 'private-root/p1', now(), now(), false, now(), '1/200/2001/', now64(6), false)"
    ))
    .await;

    ctx.execute(
        "INSERT INTO enabled_namespaces (root_namespace_id, enabled) VALUES \
         (100, true), (200, true)",
    )
    .await;

    let plan_name = ontology
        .pipeline_descriptors()
        .into_iter()
        .find(|p| p.scope == ontology::EtlScope::Namespaced)
        .unwrap()
        .name;
    ctx.execute(&format!(
        "INSERT INTO {checkpoint_table} (key, watermark, indexed_at, attempts, _version, _deleted) VALUES \
         ('ns.100.{plan_name}', now64(6), now64(6), 1, now64(6), false), \
         ('ns.200.{plan_name}', now64(6), now64(6), 1, now64(6), false)"
    ))
    .await;

    ctx.execute(&format!("SYSTEM RELOAD DICTIONARY {dict_name}"))
        .await;

    let zero_ctx = SecurityContext::new_with_roles(1, vec![])
        .unwrap()
        .with_realm(Some(Realm::SelfManaged))
        .with_internal_access(true);

    let schema = ActiveSchema::pinned_with_path_visibility_dict(Arc::clone(&ontology), true)
        .snapshot()
        .unwrap();
    let status_svc = IndexingStatusService::new(Arc::new(ctx.create_client()));
    let statuses = status_svc
        .read_scope_statuses(
            &schema,
            &zero_ctx,
            &[
                TraversalPath::new_unchecked("1/100/"),
                TraversalPath::new_unchecked("1/200/"),
            ],
        )
        .await;
    assert_eq!(statuses[0].projects.total_known, 1);
    assert_eq!(statuses[1].phase, Phase::NotStarted);
    assert!(statuses[1].last_completed_at.is_none());

    let counts_svc = ItemCountService::new(Arc::new(ctx.create_client()));
    let counts = counts_svc
        .count_items(
            &ontology,
            &zero_ctx,
            &[TraversalPath::new_unchecked("1/100/")],
        )
        .await
        .unwrap();
    assert_eq!(counts[0].counts.get("Group"), Some(&1));
    assert_eq!(counts[0].counts.get("Project"), Some(&1));
    assert!(!counts[0].counts.contains_key("Definition"));

    let subgroup_member_ctx =
        SecurityContext::new_with_roles(1, vec![AuthorizedPath::new("1/200/2001/", 30)])
            .unwrap()
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(true);
    let subgroup_statuses = status_svc
        .read_scope_statuses(
            &schema,
            &subgroup_member_ctx,
            &[TraversalPath::new_unchecked("1/200/2001/")],
        )
        .await;
    assert_eq!(subgroup_statuses[0].projects.total_known, 1);
    assert_ne!(
        subgroup_statuses[0].phase,
        Phase::NotStarted,
        "subgroup-only member of a private root must retain root plan checkpoints"
    );
}
