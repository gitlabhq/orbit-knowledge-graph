use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use clickhouse_client::ArrowClickHouseClient;
use orbit_log_fields::warn;
use query_data_model::OrbitQueryModel;
use query_engine::compiler::constants::{MAX_DYNAMIC_HYDRATION_RESULTS, hydration_node_alias};
use query_engine::compiler::{
    ColumnSelection, HydrationCompileOptions, HydrationPlan, InputNode, QueryType,
    compile_input_model,
};

use query_engine::pipeline::{
    PipelineError, PipelineObserver, PipelineStage, QueryPipelineContext,
};
use query_engine::shared::RedactionOutput;
use query_engine::shared::content::{
    ColumnResolverRegistry, EntityVirtualColumns, PropertyMap, ResolverContext,
    resolve_virtual_columns,
};
use query_engine::shared::hydration as hydration_helpers;
use query_engine::shared::{
    DebugQuery, HydrationOutput, QueryExecution, QueryExecutionLog, QueryExecutionStats,
};
use query_engine::types::QueryResult;

use orbit_utils::traversal_path::TraversalPath;

use crate::pipeline::correlation;
use crate::pipeline::metrics::count_compiler_rejection;

#[derive(Clone)]
pub struct HydrationStage;

fn drop_prefix_narrowing_for_exact_grants(
    nodes: &mut [InputNode],
    security_context: &query_engine::compiler::SecurityContext,
    data_model: &query_data_model::ClickHouseDataModel,
    narrowed_entities: &HashMap<String, Vec<TraversalPath>>,
) {
    for node in nodes {
        let Some(entity) = node.entity.as_deref() else {
            continue;
        };
        if narrowed_entities.contains_key(entity) {
            continue;
        }
        let Some(table) = data_model.entity_table(entity) else {
            continue;
        };
        let required = data_model.table_minimum_access_level(table);
        let has_exact_grant =
            data_model
                .table_internal_visibility(table)
                .into_iter()
                .any(|visibility| {
                    !security_context
                        .exact_paths_for(visibility, required)
                        .is_empty()
                });
        if has_exact_grant {
            node.traversal_paths.clear();
        }
    }
}

fn prefix_scope(security_context: &query_engine::compiler::SecurityContext) -> Vec<TraversalPath> {
    security_context
        .prefix_paths_at_least(0)
        .into_iter()
        .cloned()
        .collect()
}

impl HydrationStage {
    fn client(ctx: &QueryPipelineContext) -> Result<&Arc<ArrowClickHouseClient>, PipelineError> {
        ctx.server_extensions
            .get::<Arc<ArrowClickHouseClient>>()
            .ok_or_else(|| PipelineError::Execution("ClickHouse client not available".into()))
    }

    pub async fn resolve_owners(
        ctx: &mut QueryPipelineContext,
        query_result: &mut QueryResult,
    ) -> Result<(), PipelineError> {
        let lookups = query_result.owner_lookups();
        if lookups.is_empty() {
            return Ok(());
        }
        let data_model = ctx
            .server_extensions
            .get::<Arc<query_data_model::ClickHouseDataModel>>()
            .ok_or_else(|| PipelineError::custom("query data model missing"))?;
        let scope = prefix_scope(ctx.security_context()?);
        let mut total_ids = 0;
        let mut id_columns = HashMap::new();
        let mut nodes = Vec::new();
        for (entity_type, mut ids) in lookups {
            let Some(auth) = query_result.ctx().get_entity_auth(&entity_type) else {
                continue;
            };
            if ids.len() > MAX_DYNAMIC_HYDRATION_RESULTS {
                warn!(
                    safe(ENTITY) = entity_type.as_str(),
                    safe(COUNT) = ids.len(),
                    safe(LIMIT) = MAX_DYNAMIC_HYDRATION_RESULTS,
                    "owner lookup is capped, so nodes past the limit are redacted"
                );
                ids.truncate(MAX_DYNAMIC_HYDRATION_RESULTS);
            }
            total_ids += ids.len();
            id_columns.insert(entity_type.clone(), auth.auth_id_column.clone());
            nodes.push(InputNode {
                id: hydration_node_alias().to_string(),
                columns: Some(ColumnSelection::List(vec![auth.auth_id_column.clone()])),
                node_ids: ids,
                traversal_paths: if data_model.entity_has_traversal_path(&entity_type) {
                    scope.clone()
                } else {
                    Vec::new()
                },
                entity: Some(entity_type),
                ..InputNode::default()
            });
        }

        drop_prefix_narrowing_for_exact_grants(
            &mut nodes,
            ctx.security_context()?,
            data_model,
            &HashMap::new(),
        );
        let (property_map, _, executions) =
            Self::execute_hydration(ctx, nodes, total_ids, "owner").await?;
        ctx.phases
            .get_or_insert_default::<QueryExecutionLog>()
            .0
            .extend(executions);
        let owners = property_map
            .iter()
            .filter_map(|((entity_type, id), props)| {
                let owner_id = props.get(id_columns.get(entity_type)?)?.as_int64()?;
                Some(((entity_type.clone(), *id), *owner_id))
            })
            .collect();
        query_result.set_owner_ids(&owners);
        Ok(())
    }

    async fn resolve(
        ctx: &QueryPipelineContext,
        entity_virtual_columns: &[EntityVirtualColumns<'_>],
        property_map: &mut PropertyMap,
    ) -> Result<(), PipelineError> {
        let has_work = entity_virtual_columns.iter().any(|(_, vc)| !vc.is_empty());
        let registry = match ctx.server_extensions.get::<ColumnResolverRegistry>() {
            Some(r) => r,
            None if has_work => {
                return Err(PipelineError::ContentResolution(
                    "virtual columns requested but no ColumnResolverRegistry available".into(),
                ));
            }
            None => return Ok(()),
        };

        let resolver_ctx = ResolverContext {
            security_context: Some(ctx.security_context()?.clone()),
        };
        let requested_rows = ctx.compiled()?.input.limit as usize;

        resolve_virtual_columns(
            registry,
            &resolver_ctx,
            entity_virtual_columns,
            property_map,
            requested_rows,
        )
        .await
    }

    async fn execute_hydration(
        ctx: &QueryPipelineContext,
        nodes: Vec<InputNode>,
        total_ids: usize,
        kind: &str,
    ) -> Result<(PropertyMap, Vec<DebugQuery>, Vec<QueryExecution>), PipelineError> {
        if nodes.is_empty() {
            return Ok((HashMap::new(), Vec::new(), Vec::new()));
        }

        let client = Self::client(ctx)?;

        let hydration_input = hydration_helpers::build_hydration_input(nodes, total_ids);
        let options = HydrationCompileOptions {
            dynamic: matches!(
                ctx.compiled()?.input.query_type,
                QueryType::Neighbors | QueryType::PathFinding
            ),
            path_segment_budget: Some(orbit_utils::clickhouse::MAX_BOUND_PATH_SEGMENTS),
        };

        let data_model = ctx
            .server_extensions
            .get::<Arc<query_data_model::ClickHouseDataModel>>()
            .ok_or_else(|| PipelineError::custom("query data model missing"))?;
        let compiled = compile_input_model(
            hydration_input,
            options,
            data_model,
            ctx.security_context()?,
        )
        .inspect_err(count_compiler_rejection)
        .map_err(|e| PipelineError::Compile {
            client_safe: false,
            reason: e.rejection_reason(),
            message: e.to_string(),
        })?;

        let rendered_sql = compiled.base.render();
        let debug = if ctx.compiled()?.input.options.include_debug_sql {
            vec![DebugQuery {
                sql: compiled.base.sql.clone(),
                rendered: rendered_sql.clone(),
            }]
        } else {
            Vec::new()
        };

        let start = Instant::now();
        let mut query = client.query(&compiled.base.sql);

        let query_id = correlation::query_id(&format!("hydration-{kind}"));
        query = query.with_setting("query_id", &query_id).with_setting(
            "log_comment",
            correlation::log_comment(Some(&format!("hydration:{kind}"))),
        );
        for (key, param) in &compiled.base.params {
            query = ArrowClickHouseClient::bind_param(query, key, &param.value, &param.data_type);
        }
        let (batches, summary) = query
            .fetch_arrow_with_summary()
            .await
            .map_err(|e| PipelineError::Execution(e.to_string()))?;
        let elapsed = start.elapsed();
        let result_rows = batches.iter().map(|b| b.num_rows()).sum::<usize>() as u64;

        let stats = super::execution::apply_summary(
            QueryExecutionStats {
                result_rows,
                elapsed_ns: elapsed.as_nanos() as u64,
                ..Default::default()
            },
            summary.as_ref(),
        );

        let execution = QueryExecution {
            label: format!("hydration:{kind}"),
            rendered_sql,
            query_id,
            elapsed_ms: elapsed.as_secs_f64() * 1000.0,
            stats,
            explain_plan: None,
            explain_pipeline: None,
            query_log: None,
            processors: None,
        };

        let props = hydration_helpers::parse_hydration_batches(&batches, &ctx.ontology)?;
        Ok((props, debug, vec![execution]))
    }
}

impl PipelineStage for HydrationStage {
    type Input = RedactionOutput;
    type Output = HydrationOutput;

    async fn execute(
        &self,
        ctx: &mut QueryPipelineContext,
        obs: &mut dyn PipelineObserver,
    ) -> Result<Self::Output, PipelineError> {
        let input = ctx
            .phases
            .remove::<RedactionOutput>()
            .ok_or_else(|| PipelineError::Execution("RedactionOutput not found in phases".into()))
            .inspect_err(|e| obs.record_error(e))?;
        let t = Instant::now();
        let mut query_result = input.query_result;
        let redacted_count = input.redacted_count;
        let result_context = query_result.ctx().clone();
        let mut hydration_queries = Vec::new();
        let hydration_plan = ctx
            .compiled()
            .inspect_err(|e| obs.record_error(e))?
            .hydration
            .clone();

        match &hydration_plan {
            HydrationPlan::None => {}
            HydrationPlan::Static(templates) => {
                let (nodes, ids_count) =
                    hydration_helpers::hydrate_static(templates, &query_result)
                        .inspect_err(|e| obs.record_error(e))?;
                let (property_map, debug, executions) =
                    Self::execute_hydration(ctx, nodes, ids_count, "static")
                        .await
                        .inspect_err(|e| obs.record_error(e))?;
                hydration_queries = debug;
                for exec in &executions {
                    obs.query_executed(
                        &exec.label,
                        exec.stats.read_rows,
                        exec.stats.read_bytes,
                        exec.stats.memory_usage,
                    );
                }
                ctx.phases
                    .get_or_insert_default::<QueryExecutionLog>()
                    .0
                    .extend(executions);
                let mut property_map = property_map;
                let entity_virtuals: Vec<EntityVirtualColumns<'_>> = templates
                    .iter()
                    .map(|t| (t.entity_type.as_str(), t.virtual_columns.as_slice()))
                    .collect();
                Self::resolve(ctx, &entity_virtuals, &mut property_map)
                    .await
                    .inspect_err(|e| obs.record_error(e))?;

                hydration_helpers::strip_injected_columns(
                    &mut property_map,
                    templates
                        .iter()
                        .map(|t| (t.entity_type.as_str(), &t.injected_columns)),
                );

                if !property_map.is_empty() {
                    hydration_helpers::merge_static_properties(
                        &mut query_result,
                        &property_map,
                        templates,
                    );
                }
                hydration_helpers::apply_virtual_filters_static(&mut query_result, templates);
                hydration_helpers::strip_filter_injected_static(&mut query_result, templates);
            }
            HydrationPlan::Dynamic(entity_specs) => {
                let static_nodes: Vec<_> = result_context.nodes().cloned().collect();
                let refs = hydration_helpers::extract_dynamic_refs(&query_result, &static_nodes);
                if !refs.is_empty() {
                    let scope = ctx.security_context().map(prefix_scope).unwrap_or_default();
                    let ref_paths =
                        hydration_helpers::collect_dynamic_ref_paths(&query_result, &static_nodes);
                    let (mut nodes, ids_count) =
                        hydration_helpers::hydrate_dynamic(entity_specs, &refs, &scope, &ref_paths)
                            .inspect_err(|e| obs.record_error(e))?;
                    if let (Ok(security_context), Some(data_model)) = (
                        ctx.security_context(),
                        ctx.server_extensions
                            .get::<Arc<query_data_model::ClickHouseDataModel>>(),
                    ) {
                        drop_prefix_narrowing_for_exact_grants(
                            &mut nodes,
                            security_context,
                            data_model,
                            &ref_paths,
                        );
                    }
                    let (property_map, debug, executions) =
                        Self::execute_hydration(ctx, nodes, ids_count, "dynamic")
                            .await
                            .inspect_err(|e| obs.record_error(e))?;
                    hydration_queries = debug;
                    for exec in &executions {
                        obs.query_executed(
                            &exec.label,
                            exec.stats.read_rows,
                            exec.stats.read_bytes,
                            exec.stats.memory_usage,
                        );
                    }
                    ctx.phases
                        .get_or_insert_default::<QueryExecutionLog>()
                        .0
                        .extend(executions);
                    let mut property_map = property_map;
                    let entity_virtuals: Vec<EntityVirtualColumns<'_>> = entity_specs
                        .iter()
                        .map(|s| (s.entity_type.as_str(), s.virtual_columns.as_slice()))
                        .collect();
                    Self::resolve(ctx, &entity_virtuals, &mut property_map)
                        .await
                        .inspect_err(|e| obs.record_error(e))?;

                    hydration_helpers::strip_injected_columns(
                        &mut property_map,
                        entity_specs
                            .iter()
                            .map(|s| (s.entity_type.as_str(), &s.injected_columns)),
                    );

                    hydration_helpers::merge_dynamic_properties(&mut query_result, &property_map);
                    hydration_helpers::merge_static_node_properties(
                        &mut query_result,
                        &property_map,
                        &static_nodes,
                    );
                }
            }
        }

        obs.hydrated(t.elapsed());
        Ok(HydrationOutput {
            query_result,
            result_context,
            redacted_count,
            hydration_queries,
        })
    }
}

#[cfg(test)]
mod tests {
    use clickhouse_client::ClickHouseConfigurationExt;
    use ontology::Ontology;
    use query_engine::compiler::{AuthorizedPath, Frontend, SecurityContext, compile_model};
    use query_engine::pipeline::TypeMap;

    use super::*;
    use crate::pipeline::metrics::testkit::Recorder;

    #[tokio::test]
    async fn a_hydration_compile_rejection_is_counted() {
        let recorder = Recorder::install();
        let ontology = Arc::new(Ontology::load_embedded().unwrap());
        let security = SecurityContext::new(1, vec!["1/".into()]).unwrap();
        let data_model = query_engine::compiler::data_model::clickhouse(
            Arc::clone(&ontology),
            orbit_server_config::AppConfig::embedded_defaults().query,
        )
        .unwrap();
        let compiled = compile_model(
            "MATCH (u:User {id: 1}) RETURN u.username",
            Frontend::Gql,
            &data_model,
            Some(&security),
        )
        .unwrap();
        let mut server_extensions = TypeMap::default();
        server_extensions.insert(Arc::new(
            orbit_server_config::AppConfig::embedded_defaults()
                .graph
                .build_client("graph"),
        ));
        server_extensions.insert(data_model);
        let ctx = QueryPipelineContext {
            query: String::new(),
            frontend: Frontend::Gql,
            compiled: Some(Arc::new(compiled)),
            ontology,
            security_context: Some(security),
            server_extensions,
            phases: TypeMap::default(),
        };
        let node = InputNode {
            id: "x".into(),
            entity: Some("NoSuchEntity".into()),
            node_ids: vec![1],
            ..InputNode::default()
        };

        let error = HydrationStage::execute_hydration(&ctx, vec![node], 1, "static")
            .await
            .unwrap_err();

        assert!(matches!(error, PipelineError::Compile { .. }), "{error}");
        assert_eq!(recorder.compiler_rejections(), ["lowering"]);
    }

    fn project_node(entity: &str) -> InputNode {
        InputNode {
            id: "hydrate".into(),
            entity: Some(entity.into()),
            node_ids: vec![1],
            traversal_paths: vec!["1/22/".into()],
            ..InputNode::default()
        }
    }

    fn caller_with_exact_grant(scope: ontology::InternalVisibility) -> SecurityContext {
        SecurityContext::new_with_roles(
            1,
            vec![
                AuthorizedPath::new("1/22/", 20),
                AuthorizedPath::exact("1/100/1001/", 20, vec![scope]),
            ],
        )
        .unwrap()
    }

    fn narrowed_by(
        entity: &str,
        security: &SecurityContext,
        ref_paths: &HashMap<String, Vec<TraversalPath>>,
    ) -> Vec<TraversalPath> {
        let data_model = query_engine::compiler::data_model::clickhouse(
            Arc::new(Ontology::load_embedded().unwrap()),
            orbit_server_config::AppConfig::embedded_defaults().query,
        )
        .unwrap();
        let mut nodes = vec![project_node(entity)];
        drop_prefix_narrowing_for_exact_grants(&mut nodes, security, &data_model, ref_paths);
        nodes.remove(0).traversal_paths
    }

    #[test]
    fn an_exact_grant_for_the_table_stops_narrowing_to_member_prefixes() {
        let security = caller_with_exact_grant(ontology::InternalVisibility::Project);

        assert!(narrowed_by("Project", &security, &HashMap::new()).is_empty());
    }

    #[test]
    fn a_grant_for_another_scope_or_an_unopted_entity_keeps_the_member_prefixes() {
        let security = caller_with_exact_grant(ontology::InternalVisibility::Group);

        assert_eq!(
            narrowed_by("Project", &security, &HashMap::new()),
            vec![TraversalPath::from("1/22/")]
        );
        assert_eq!(
            narrowed_by("WorkItem", &security, &HashMap::new()),
            vec![TraversalPath::from("1/22/")]
        );
    }

    #[test]
    fn dynamic_hydration_keeps_ref_paths_and_clears_only_the_prefix_fallback() {
        let security = caller_with_exact_grant(ontology::InternalVisibility::Project);
        let ref_paths =
            HashMap::from([("Project".to_string(), vec![TraversalPath::from("1/22/")])]);

        assert_eq!(
            narrowed_by("Project", &security, &ref_paths),
            vec![TraversalPath::from("1/22/")]
        );
        assert!(narrowed_by("Project", &security, &HashMap::new()).is_empty());
    }
}
