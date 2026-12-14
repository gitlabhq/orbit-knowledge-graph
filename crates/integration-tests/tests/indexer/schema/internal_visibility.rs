use std::sync::Arc;

use clickhouse_client::FromArrowColumn;
use indexer::orchestrator::scheduled::ScheduledTask;
use indexer::orchestrator::scheduled::enabled_namespaces_reconciliation::{
    EnabledNamespacesReconciler, reconcile_enabled_namespaces,
};
use indexer::schema::version::{SCHEMA_VERSION, ensure_version_table, mark_version_active};
use integration_testkit::{GRAPH_SCHEMA_SQL, SIPHON_SCHEMA_SQL, TestContext, t};
use ontology::Ontology;
use orbit_migrations::execute::{create_unversioned_definitions, replace_query_dictionaries};
use orbit_migrations::schema::{DictionaryCredentials, GraphSchema};
use orbit_server_config::AppConfig;

fn embedded_ontology() -> Ontology {
    Ontology::load_embedded().unwrap()
}

async fn ensure_unversioned_tables(
    client: &clickhouse_client::ArrowClickHouseClient,
    ontology: &Ontology,
) {
    let schema = GraphSchema::from_ontology_replicated(ontology, client.is_replicated()).unwrap();
    create_unversioned_definitions(client, &schema)
        .await
        .unwrap();
}

fn dictionary_credentials(ctx: &TestContext) -> DictionaryCredentials {
    let config = &ctx.config;
    DictionaryCredentials {
        database: config.database.clone(),
        user: config.username.clone(),
        password: config.password.clone(),
    }
}

async fn lookup_mask(ctx: &TestContext, dict_name: &str, traversal_path: &str) -> i64 {
    let batches = ctx
        .create_client()
        .query(&format!(
            "SELECT dictGetOrDefault('{dict_name}', 'capability_mask', {{path:String}}, toInt64(0))"
        ))
        .param("path", traversal_path)
        .fetch_arrow()
        .await
        .unwrap();
    i64::extract_column(&batches, 0).unwrap()[0]
}

async fn reload_dict(ctx: &TestContext, dict_name: &str) {
    ctx.execute(&format!("SYSTEM RELOAD DICTIONARY {dict_name}"))
        .await;
}

#[tokio::test]
async fn visibility_dictionary_reflects_transitions_and_survives_optimize_cleanup() {
    let ctx = TestContext::dedicated(&[SIPHON_SCHEMA_SQL, &GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();

    let ontology = embedded_ontology();
    ensure_unversioned_tables(&client, &ontology).await;
    replace_query_dictionaries(
        &client,
        &ontology,
        &dictionary_credentials(&ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();
    replace_query_dictionaries(
        &client,
        &ontology,
        &dictionary_credentials(&ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();

    let dict_name = t("gl_path_visibility_dict");
    let group_table = t("gl_group");
    let project_table = t("gl_project");

    ctx.execute(&format!(
        "INSERT INTO {group_table} (id, name, visibility_level, full_path, created_at, updated_at, traversal_path, _version, _deleted) VALUES \
         (100, 'internal-root', 'internal', 'internal-root', now(), now(), '1/100/', '2026-01-01 00:00:00.000000', false), \
         (200, 'private-root', 'private', 'private-root', now(), now(), '1/200/', '2026-01-01 00:00:00.000000', false)"
    ))
    .await;

    ctx.execute(&format!(
        "INSERT INTO {project_table} (id, name, visibility_level, full_path, created_at, updated_at, last_activity_at, traversal_path, _version, _deleted) VALUES \
         (1001, 'internal-proj', 'internal', 'internal-root/p1', now(), now(), now(), '1/100/1001/', '2026-01-01 00:00:00.000000', false), \
         (1002, 'private-proj', 'private', 'internal-root/p2', now(), now(), now(), '1/100/1002/', '2026-01-01 00:00:00.000000', false)"
    ))
    .await;

    reload_dict(&ctx, &dict_name).await;
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/100/").await, 1);
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/200/").await, 0);
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/100/1001/").await, 6);
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/100/1002/").await, 0);
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/999/").await, 0);

    ctx.execute(&format!(
        "INSERT INTO {project_table} (id, name, visibility_level, full_path, created_at, updated_at, last_activity_at, traversal_path, _version, _deleted) VALUES \
         (1001, 'internal-proj', 'private', 'internal-root/p1', now(), now(), now(), '1/100/1001/', '2026-01-02 00:00:00.000000', false)"
    ))
    .await;
    reload_dict(&ctx, &dict_name).await;
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/100/1001/").await, 0);

    ctx.execute(
        "INSERT INTO enabled_namespaces (root_namespace_id, enabled, _version) VALUES \
         (100, true, '2026-01-01 00:00:00.000000'), \
         (100, false, '2026-01-02 00:00:00.000000')",
    )
    .await;
    ctx.execute("OPTIMIZE TABLE enabled_namespaces FINAL").await;
    reload_dict(&ctx, &dict_name).await;
    assert_eq!(
        lookup_mask(&ctx, &dict_name, "1/100/").await,
        0,
        "disabled root must stay excluded after OPTIMIZE TABLE ... FINAL"
    );

    ctx.execute(
        "INSERT INTO enabled_namespaces (root_namespace_id, enabled, _version) VALUES \
         (100, true, '2026-01-03 00:00:00.000000')",
    )
    .await;
    reload_dict(&ctx, &dict_name).await;
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/100/").await, 1);
}

#[tokio::test]
async fn reconcile_enabled_namespaces_backfills_pre_upgrade_disabled_and_reenrolled_roots() {
    let ctx = TestContext::dedicated(&[SIPHON_SCHEMA_SQL, &GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();

    let ontology = embedded_ontology();
    ensure_unversioned_tables(&client, &ontology).await;
    replace_query_dictionaries(
        &client,
        &ontology,
        &dictionary_credentials(&ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();

    let dict_name = t("gl_path_visibility_dict");
    let group_table = t("gl_group");

    ctx.execute(&format!(
        "INSERT INTO {group_table} (id, name, visibility_level, full_path, created_at, updated_at, traversal_path, _version, _deleted) VALUES \
         (100, 'active-root', 'internal', 'active-root', now(), now(), '1/100/', '2026-01-01 00:00:00.000000', false), \
         (200, 'disabled-root', 'internal', 'disabled-root', now(), now(), '1/200/', '2026-01-01 00:00:00.000000', false), \
         (300, 'reenrolled-root', 'internal', 'reenrolled-root', now(), now(), '1/300/', '2026-01-01 00:00:00.000000', false)"
    ))
    .await;

    ctx.execute(
        "INSERT INTO siphon_knowledge_graph_enabled_namespaces \
         (id, root_namespace_id, created_at, updated_at, traversal_path, _siphon_replicated_at, _siphon_deleted) VALUES \
         (1, 100, now(), now(), '1/100/', '2026-01-01 00:00:00.000000', false), \
         (2, 200, now(), now(), '1/200/', '2026-01-01 00:00:00.000000', false), \
         (2, 200, now(), now(), '1/200/', '2026-01-02 00:00:00.000000', true), \
         (3, 300, now(), now(), '1/300/', '2026-01-01 00:00:00.000000', true), \
         (4, 300, now(), now(), '1/300/', '2026-01-02 00:00:00.000000', false)",
    )
    .await;

    let count = reconcile_enabled_namespaces(&client, &client)
        .await
        .unwrap();
    assert_eq!(count, 3);

    let noop_count = reconcile_enabled_namespaces(&client, &client)
        .await
        .unwrap();
    assert_eq!(
        noop_count, 0,
        "second reconcile with unchanged datalake state must insert 0 rows"
    );

    ctx.execute("OPTIMIZE TABLE enabled_namespaces FINAL").await;
    reload_dict(&ctx, &dict_name).await;

    assert_eq!(lookup_mask(&ctx, &dict_name, "1/100/").await, 1);
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/200/").await, 0);
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/300/").await, 1);
}

#[tokio::test]
async fn reconcile_older_datalake_timestamp_does_not_overwrite_newer_cdc_disable() {
    let ctx = TestContext::dedicated(&[SIPHON_SCHEMA_SQL, &GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();

    let ontology = embedded_ontology();
    ensure_unversioned_tables(&client, &ontology).await;
    replace_query_dictionaries(
        &client,
        &ontology,
        &dictionary_credentials(&ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();

    let dict_name = t("gl_path_visibility_dict");
    let group_table = t("gl_group");

    ctx.execute(&format!(
        "INSERT INTO {group_table} (id, name, visibility_level, full_path, created_at, updated_at, traversal_path, _version, _deleted) VALUES \
         (100, 'disabled-via-cdc', 'internal', 'disabled-via-cdc', now(), now(), '1/100/', '2026-01-01 00:00:00.000000', false)"
    ))
    .await;

    ctx.execute(
        "INSERT INTO siphon_knowledge_graph_enabled_namespaces \
         (id, root_namespace_id, created_at, updated_at, traversal_path, _siphon_replicated_at, _siphon_deleted) VALUES \
         (1, 100, now(), now(), '1/100/', '2026-01-01 00:00:00.000000', false)",
    )
    .await;

    ctx.execute(
        "INSERT INTO enabled_namespaces (root_namespace_id, enabled, _version) VALUES \
         (100, false, '2026-01-02 00:00:00.000000')",
    )
    .await;

    let count = reconcile_enabled_namespaces(&client, &client)
        .await
        .unwrap();
    assert_eq!(count, 0);

    ctx.execute("OPTIMIZE TABLE enabled_namespaces FINAL").await;
    reload_dict(&ctx, &dict_name).await;

    assert_eq!(
        lookup_mask(&ctx, &dict_name, "1/100/").await,
        0,
        "stale datalake reconcile timestamp must not overwrite a newer CDC disable"
    );
}

#[tokio::test]
async fn periodic_reconciler_populates_mirror_and_creates_deferred_dictionary() {
    let ctx = TestContext::dedicated(&[SIPHON_SCHEMA_SQL, &GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();
    let ontology = embedded_ontology();
    ensure_unversioned_tables(&client, &ontology).await;

    let dict_name = t("gl_path_visibility_dict");
    let group_table = t("gl_group");
    ctx.execute(&format!(
        "INSERT INTO {group_table} (id, name, visibility_level, full_path, created_at, updated_at, traversal_path, _version, _deleted) VALUES \
         (100, 'active-root', 'internal', 'active-root', now(), now(), '1/100/', '2026-01-01 00:00:00.000000', false), \
         (200, 'disabled-root', 'internal', 'disabled-root', now(), now(), '1/200/', '2026-01-01 00:00:00.000000', false)"
    ))
    .await;
    ctx.execute(
        "INSERT INTO siphon_knowledge_graph_enabled_namespaces \
         (id, root_namespace_id, created_at, updated_at, traversal_path, _siphon_replicated_at, _siphon_deleted) VALUES \
         (1, 100, now(), now(), '1/100/', '2026-01-01 00:00:00.000000', false), \
         (2, 200, now(), now(), '1/200/', '2026-01-01 00:00:00.000000', false), \
         (2, 200, now(), now(), '1/200/', '2026-01-02 00:00:00.000000', true)",
    )
    .await;

    let reconciler = EnabledNamespacesReconciler::new(
        client.clone(),
        client,
        Arc::new(embedded_ontology()),
        dictionary_credentials(&ctx),
        AppConfig::embedded_defaults()
            .schedule
            .tasks
            .namespace_freshness
            .schedule,
        false,
    );
    reconciler.run().await.unwrap();

    assert_eq!(lookup_mask(&ctx, &dict_name, "1/100/").await, 1);
    assert_eq!(lookup_mask(&ctx, &dict_name, "1/200/").await, 0);
}
