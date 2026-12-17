use std::sync::Arc;

use clickhouse_client::FromArrowColumn;
use indexer::schema::version::{SCHEMA_VERSION, ensure_version_table, mark_version_active};
use integration_testkit::{GRAPH_SCHEMA_SQL, TestContext, t};
use orbit_migrations::execute::{create_unversioned_definitions, replace_query_dictionaries};
use orbit_migrations::schema::{DictionaryCredentials, GraphSchema};
use orbit_server::auth::{
    Claims, ExactGrantPolicy, TraversalPathClaim, build_security_context, restrict_exact_grants,
};
use orbit_server::path_visibility::PathVisibilityCache;
use query_engine::compiler::{Frontend, SecurityContext, compile_model, data_model};

use crate::common::DummyClaims;

const PATH_VISIBILITY_DICT: &str = "gl_path_visibility_dict";

pub(crate) fn caller_context(
    cache: &PathVisibilityCache,
    internal_access: bool,
    member_paths: &[&str],
) -> SecurityContext {
    let mut claims = Claims::dummy();
    claims.admin = false;
    claims.realm = Some("self-managed".into());
    claims.internal_access = internal_access;
    claims.group_traversal_ids = member_paths
        .iter()
        .map(|path| TraversalPathClaim {
            path: (*path).into(),
            access_levels: vec![20],
        })
        .collect();
    build_security_context(&claims, &cache.visible_paths()).unwrap()
}

fn compile_as_server(
    gql: &str,
    model: &Arc<query_data_model::ClickHouseDataModel>,
    security_ctx: &SecurityContext,
) -> query_engine::compiler::CompiledQueryContext {
    let query_type = query_engine::compiler::gql::parse_query(gql)
        .ok()
        .map(|parsed| parsed.input.query_type);
    let scoped = restrict_exact_grants(security_ctx.clone(), ExactGrantPolicy::Query(query_type));
    compile_model(gql, Frontend::Gql, model, Some(&scoped)).unwrap()
}

async fn ensure_unversioned_tables(
    client: &clickhouse_client::ArrowClickHouseClient,
    ontology: &ontology::Ontology,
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
    let model = data_model::clickhouse(
        Arc::clone(ontology),
        orbit_server_config::AppConfig::embedded_defaults().query,
    )
    .unwrap();
    let compiled = compile_as_server(gql, &model, security_ctx);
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
async fn internal_visibility_end_to_end_queries() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();

    let ontology = versioned_ontology();
    ensure_unversioned_tables(&client, &ontology).await;
    replace_query_dictionaries(
        &client,
        &ontology,
        &dictionary_credentials(&ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();

    let group_table = t("gl_group");
    let project_table = t("gl_project");
    let dict_name = t(PATH_VISIBILITY_DICT);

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

    let cache = PathVisibilityCache::new();
    let version = *SCHEMA_VERSION;
    cache.refresh(&client, version).await.unwrap();

    let zero_ctx = caller_context(&cache, true, &[]);
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &zero_ctx).await,
        vec![1001]
    );

    let hybrid_ctx = caller_context(&cache, true, &["1/100/1002/"]);
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &hybrid_ctx).await,
        vec![1001, 1002]
    );

    let member_only = caller_context(&cache, false, &["1/100/1002/"]);
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &member_only).await,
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
async fn path_visibility_cache_fails_closed_on_missing_or_broken_dictionary() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let client = ctx.create_client();
    let version = *SCHEMA_VERSION;
    let dict_name = t(PATH_VISIBILITY_DICT);
    let cache = PathVisibilityCache::new();

    assert!(cache.refresh(&client, version).await.is_err());
    assert!(cache.visible_paths().is_empty());

    ctx.execute(&format!(
        "CREATE DICTIONARY {dict_name} (traversal_path String, capability_mask Int64) \
         PRIMARY KEY traversal_path \
         SOURCE(CLICKHOUSE(USER '{}' QUERY 'SELECT traversal_path, capability_mask FROM nonexistent_source_table')) \
         LIFETIME(MIN 5 MAX 15) \
         LAYOUT(COMPLEX_KEY_HASHED())",
        ctx.config.username
    ))
    .await;
    assert!(cache.refresh(&client, version).await.is_err());
    assert!(cache.visible_paths().is_empty());

    ctx.execute(&format!("DROP DICTIONARY {dict_name}")).await;
    let ontology = versioned_ontology();
    ensure_unversioned_tables(&client, &ontology).await;
    replace_query_dictionaries(&client, &ontology, &dictionary_credentials(&ctx), version)
        .await
        .unwrap();
    assert_eq!(cache.refresh(&client, version).await.unwrap(), 0);
}

async fn run_gql(
    ctx: &TestContext,
    ontology: &Arc<ontology::Ontology>,
    security_ctx: &SecurityContext,
    gql: &str,
) -> Vec<arrow::record_batch::RecordBatch> {
    let model = data_model::clickhouse(
        Arc::clone(ontology),
        orbit_server_config::AppConfig::embedded_defaults().query,
    )
    .unwrap();
    let compiled = compile_as_server(gql, &model, security_ctx);
    let client = ctx.create_client();
    let mut query = client.query(&compiled.base.sql);
    for (name, param) in &compiled.base.params {
        query = query.param(name, param.value.clone());
    }
    query.fetch_arrow().await.unwrap()
}

async fn total_rows(
    ctx: &TestContext,
    ontology: &Arc<ontology::Ontology>,
    security_ctx: &SecurityContext,
    gql: &str,
) -> usize {
    run_gql(ctx, ontology, security_ctx, gql)
        .await
        .iter()
        .map(|batch| batch.num_rows())
        .sum()
}

async fn count_total(
    ctx: &TestContext,
    ontology: &Arc<ontology::Ontology>,
    security_ctx: &SecurityContext,
    gql: &str,
) -> i64 {
    run_gql(ctx, ontology, security_ctx, gql)
        .await
        .iter()
        .map(|batch| {
            let column = batch.column_by_name("total").expect("total column");
            let cast = arrow::compute::cast(column, &arrow::datatypes::DataType::Int64).unwrap();
            let values = cast
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap();
            values.iter().flatten().sum::<i64>()
        })
        .sum()
}

pub(crate) async fn seed_internal_group_with_private_repo(
    ctx: &TestContext,
) -> Arc<ontology::Ontology> {
    let client = ctx.create_client();
    ensure_version_table(&client).await.unwrap();
    mark_version_active(&client, *SCHEMA_VERSION).await.unwrap();
    let ontology = versioned_ontology();
    ensure_unversioned_tables(&client, &ontology).await;
    replace_query_dictionaries(
        &client,
        &ontology,
        &dictionary_credentials(ctx),
        *SCHEMA_VERSION,
    )
    .await
    .unwrap();
    ctx.execute(&format!(
        "INSERT INTO {} (id, name, visibility_level, full_path, created_at, updated_at, traversal_path, _version, _deleted) VALUES \
         (100, 'internal-root', 'internal', 'internal-root', now(), now(), '1/100/', now64(6), false)",
        t("gl_group")
    ))
    .await;
    ctx.execute(&format!(
        "INSERT INTO {} (id, name, visibility_level, full_path, created_at, updated_at, archived, last_activity_at, traversal_path, _version, _deleted) VALUES \
         (1001, 'internal-proj', 'internal', 'internal-root/p1', now(), now(), false, now(), '1/100/1001/', now64(6), false), \
         (1002, 'private-under-internal', 'private', 'internal-root/p2', now(), now(), false, now(), '1/100/1002/', now64(6), false)",
        t("gl_project")
    ))
    .await;
    ctx.execute("INSERT INTO enabled_namespaces (root_namespace_id, enabled) VALUES (100, true)")
        .await;
    ctx.execute(&format!(
        "INSERT INTO {} (id, iid, title, description, state, work_item_type, confidential, project_id, namespace_id, traversal_path, created_at, updated_at, closed_at, _version, _deleted) VALUES \
         (501, 1, 'CVE-2026-0001 embargoed RCE', 'secret', 'opened', 'issue', true, 1001, 1001, '1/100/1001/', now(), now(), now(), now64(6), false), \
         (502, 2, 'public issue', '', 'opened', 'issue', false, 1001, 1001, '1/100/1001/', now(), now(), now(), now64(6), false)",
        t("gl_work_item")
    ))
    .await;
    ctx.execute(&format!(
        "INSERT INTO {} (id, project_id, branch, commit_sha, file_path, fqn, name, definition_type, start_line, end_line, start_byte, end_byte, start_char, end_char, traversal_path, _version, _deleted) VALUES \
         (10001, 1001, 'main', 'abc', 'src/a.rs', 'A#callee', 'callee', 'Method', 1, 2, 0, 0, 0, 0, '1/100/1001/', now64(6), false), \
         (10002, 1001, 'main', 'abc', 'src/b.rs', 'B#caller', 'caller', 'Method', 3, 4, 0, 0, 0, 0, '1/100/1001/', now64(6), false)",
        t("gl_definition")
    ))
    .await;
    ctx.execute(&format!(
        "SYSTEM RELOAD DICTIONARY {}",
        t(PATH_VISIBILITY_DICT)
    ))
    .await;
    ontology
}

#[tokio::test]
async fn exact_grants_open_only_group_project_and_code_rows_and_never_aggregations() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let ontology = seed_internal_group_with_private_repo(&ctx).await;
    let cache = PathVisibilityCache::new();
    cache
        .refresh(&ctx.create_client(), *SCHEMA_VERSION)
        .await
        .unwrap();
    let caller = caller_context(&cache, true, &[]);

    for gql in [
        "MATCH (wi:WorkItem) WHERE wi.project_id = 1001 RETURN wi.id LIMIT 10",
        "MATCH (wi:WorkItem) WHERE wi.project_id = 1001 AND wi.confidential = true RETURN wi.id LIMIT 10",
    ] {
        assert_eq!(total_rows(&ctx, &ontology, &caller, gql).await, 0, "{gql}");
    }
    for gql in [
        "MATCH (wi:WorkItem) WHERE wi.project_id = 1001 AND wi.confidential = true RETURN count(wi) AS total",
        "MATCH (wi:WorkItem) WHERE wi.project_id = 1001 AND wi.title = 'CVE-2026-0001 embargoed RCE' RETURN count(wi) AS total",
        "MATCH (d:Definition) WHERE d.project_id = 1001 AND d.file_path = 'src/a.rs' RETURN count(d) AS total",
        "MATCH (d:Definition) WHERE d.project_id = 1001 RETURN count(d) AS total",
        "MATCH (p:Project) WHERE p.id IN [1001, 1002] RETURN count(p) AS total",
    ] {
        assert_eq!(count_total(&ctx, &ontology, &caller, gql).await, 0, "{gql}");
    }

    assert_eq!(
        execute_ids(
            &ctx,
            &ontology,
            &caller,
            "MATCH (d:Definition) WHERE d.project_id = 1001 RETURN d.id ORDER BY d.id ASC LIMIT 10",
            "d_id",
        )
        .await,
        vec![10001, 10002]
    );
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &caller).await,
        vec![1001]
    );
}

#[tokio::test]
async fn large_visible_sets_are_chunked_and_an_oversized_set_falls_back_to_memberships() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let ontology = seed_internal_group_with_private_repo(&ctx).await;
    let client = ctx.create_client();
    let cache = PathVisibilityCache::new();
    let insert_projects = |first: usize, count: usize| {
        format!(
            "INSERT INTO {} (id, name, visibility_level, full_path, created_at, updated_at, archived, last_activity_at, traversal_path, _version, _deleted) \
             SELECT {first} + number, 'p', 'internal', 'x', now(), now(), false, now(), concat('1/100/', toString({first} + number), '/'), now64(6), false FROM numbers({count})",
            t("gl_project")
        )
    };
    let reload = || format!("SYSTEM RELOAD DICTIONARY {}", t(PATH_VISIBILITY_DICT));

    ctx.execute(&insert_projects(1_000_000, 20_000)).await;
    ctx.execute(&reload()).await;
    cache.refresh(&client, *SCHEMA_VERSION).await.unwrap();
    let member = caller_context(&cache, true, &["1/100/1002/"]);
    assert!(member.traversal_paths.len() > 20_000);
    let ids = execute_project_ids(&ctx, &ontology, &member).await;
    assert_eq!(&ids[..3], &[1001, 1002, 1_000_000]);

    ctx.execute(&insert_projects(2_000_000, 40_000)).await;
    ctx.execute(&reload()).await;
    cache.refresh(&client, *SCHEMA_VERSION).await.unwrap();
    assert!(cache.visible_paths().is_empty());
    let member = caller_context(&cache, true, &["1/100/1002/"]);
    assert_eq!(
        execute_project_ids(&ctx, &ontology, &member).await,
        vec![1002]
    );
}

struct ServerRun {
    row_count: usize,
    redacted_count: usize,
    nodes: Vec<String>,
    totals: Vec<i64>,
}

struct AuthorizeEverything;

impl query_engine::pipeline::PipelineStage for AuthorizeEverything {
    type Input = query_engine::shared::ExtractionOutput;
    type Output = query_engine::shared::AuthorizationOutput;

    async fn execute(
        &self,
        ctx: &mut query_engine::pipeline::QueryPipelineContext,
        _obs: &mut dyn query_engine::pipeline::PipelineObserver,
    ) -> Result<Self::Output, query_engine::pipeline::PipelineError> {
        let mut input = ctx
            .phases
            .remove::<query_engine::shared::ExtractionOutput>()
            .unwrap();
        orbit_server::pipeline::HydrationStage::resolve_owners(ctx, &mut input.query_result)
            .await?;
        let authorizations = input
            .query_result
            .resource_checks()
            .iter()
            .map(|c| orbit_server::redaction::ResourceAuthorization {
                resource_type: c.resource_type.clone(),
                authorized: c.ids.iter().map(|id| (*id, true)).collect(),
            })
            .collect();
        Ok(query_engine::shared::AuthorizationOutput {
            query_result: input.query_result,
            authorizations,
        })
    }
}

async fn run_server_pipeline(
    ctx: &TestContext,
    ontology: &Arc<ontology::Ontology>,
    cache: &Arc<PathVisibilityCache>,
    member_paths: &[&str],
    gql: &str,
    with_routing: bool,
) -> ServerRun {
    use orbit_server::pipeline::{
        ClickHouseExecutor, HydrationStage, RedactionStage, RoutingStage, SecurityStage,
    };
    use query_engine::formatters::{GraphFormatter, ResultFormatter};
    use query_engine::pipeline::{
        NoOpObserver, PipelineRunner, PipelineStage, QueryPipelineContext, TypeMap,
    };
    use query_engine::shared::{CompilationStage, ExecutionStage, ExtractionStage, OutputStage};

    let mut claims = Claims::dummy();
    claims.admin = false;
    claims.realm = Some("self-managed".into());
    claims.internal_access = true;
    claims.group_traversal_ids = member_paths
        .iter()
        .map(|path| TraversalPathClaim {
            path: (*path).into(),
            access_levels: vec![20],
        })
        .collect();
    let model: Arc<query_data_model::ClickHouseDataModel> = data_model::clickhouse(
        Arc::clone(ontology),
        orbit_server_config::AppConfig::embedded_defaults().query,
    )
    .unwrap();
    let mut server_extensions = TypeMap::default();
    server_extensions.insert(Arc::new(ctx.create_client()));
    server_extensions.insert(model);
    server_extensions.insert(claims);
    server_extensions.insert(Arc::clone(cache));
    server_extensions.insert(query_engine::shared::content::ColumnResolverRegistry::new());
    let mut pctx = QueryPipelineContext {
        frontend: Frontend::Gql,
        query: gql.to_string(),
        compiled: None,
        ontology: Arc::clone(ontology),
        security_context: None,
        server_extensions,
        phases: TypeMap::default(),
    };
    let mut obs = NoOpObserver;
    if with_routing {
        RoutingStage.execute(&mut pctx, &mut obs).await.unwrap();
    }
    let executor = ClickHouseExecutor {
        migration_version: *SCHEMA_VERSION,
    };
    let result = async {
        PipelineRunner::start(&mut pctx, &mut obs)
            .then(&SecurityStage)
            .await?
            .then(&CompilationStage::<query_data_model::ClickHouseDataModel>::default())
            .await?
            .then(&ExecutionStage(executor))
            .await?
            .then(&ExtractionStage)
            .await?
            .then(&AuthorizeEverything)
            .await?
            .then(&RedactionStage)
            .await?
            .then(&HydrationStage)
            .await?
            .then(&OutputStage)
            .await?
            .finish()
            .ok_or_else(|| query_engine::pipeline::PipelineError::custom("no output"))
    }
    .await;
    let output = result.unwrap();
    let value = GraphFormatter.format(&output);
    let nodes = value["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| format!("{}:{}", node["type"].as_str().unwrap(), node["id"]))
        .collect();
    let totals = value["rows"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row["total"].as_i64())
                .collect()
        })
        .unwrap_or_default();
    ServerRun {
        row_count: output.row_count,
        redacted_count: output.redacted_count,
        nodes,
        totals,
    }
}

#[tokio::test]
async fn server_pipeline_scopes_exact_grants_by_query_type_and_hydrates_them() {
    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    let ontology = seed_internal_group_with_private_repo(&ctx).await;
    ctx.execute(&format!(
        "INSERT INTO {} (traversal_path, project_id, branch, source_id, source_kind, relationship_kind, target_id, target_kind, _version, _deleted) VALUES \
         ('1/100/1001/', 1001, 'main', 10002, 'Definition', 'CALLS', 10001, 'Definition', now64(6), false)",
        t("gl_code_edge")
    ))
    .await;
    let cache = PathVisibilityCache::new();
    cache
        .refresh(&ctx.create_client(), *SCHEMA_VERSION)
        .await
        .unwrap();
    let run = |members: &'static [&'static str], gql: &'static str, with_routing: bool| {
        run_server_pipeline(&ctx, &ontology, &cache, members, gql, with_routing)
    };

    let neighbors = "MATCH (d:Definition)-[:CALLS]-(n) WHERE d.id = 10002 RETURN d, n";
    let traversal = "MATCH (d:Definition) WHERE d.project_id = 1001 RETURN d.id, d.name ORDER BY d.id ASC LIMIT 10";
    let definition_count =
        "MATCH (d:Definition) WHERE d.project_id = 1001 RETURN count(d) AS total";
    let project_count = "MATCH (p:Project) WHERE p.id IN [1001, 1002] RETURN count(p) AS total";

    for members in [&[][..], &["1/22/"][..], &["1/100/1002/"][..]] {
        let neighbor_run = run(members, neighbors, true).await;
        assert!(
            neighbor_run
                .nodes
                .iter()
                .any(|node| node == "Definition:\"10001\"")
                && neighbor_run.redacted_count == 0,
            "{members:?}: owner hydration lost the exact grant: {:?} redacted={}",
            neighbor_run.nodes,
            neighbor_run.redacted_count
        );
        assert_eq!(
            run(members, traversal, true).await.row_count,
            2,
            "{members:?}"
        );
        assert_eq!(
            run(members, definition_count, true).await.totals,
            vec![0],
            "{members:?}"
        );
        assert_eq!(
            run(members, traversal, false).await.row_count,
            0,
            "{members:?}: a query without a parsed type must fail closed"
        );
    }
    assert_eq!(run(&[], project_count, true).await.totals, vec![0]);
    assert_eq!(
        run(&["1/100/1002/"], project_count, true).await.totals,
        vec![1]
    );
    assert_eq!(
        run(&["1/100/1001/"], definition_count, true).await.totals,
        vec![2]
    );
}
