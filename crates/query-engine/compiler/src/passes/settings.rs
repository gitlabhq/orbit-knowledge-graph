use settings::{DuckDbConfig, DuckDbSettings, QueryConfig, QuerySettings};

use crate::ast::visit::{visit_queries, visit_relations};
use crate::ast::{Node, TableRef};
use crate::error::Result;
use crate::input::{Input, QueryType};
use crate::passes::plan::QueryPlan;

const PATHFINDING_EXECUTION_TIME_CEILING_SECONDS: u64 = 15;
const PATHFINDING_MEMORY_CEILING_BYTES: u64 = 15 * 1024 * 1024 * 1024;

const IN_SUBQUERY_INDEX_MAX_VALUES: u64 = 1_000_000;

pub trait BackendSettings {
    type Config: BackendConfig;

    fn config(&self, input: &Input, node: &Node, plan: &QueryPlan) -> Result<Self::Config>;
}

pub trait BackendConfig: Clone + std::fmt::Debug {
    fn sql_settings(&self) -> std::result::Result<Vec<(String, String)>, String>;
}

impl BackendConfig for QueryConfig {
    fn sql_settings(&self) -> std::result::Result<Vec<(String, String)>, String> {
        self.to_clickhouse_settings()
    }
}

impl BackendConfig for DuckDbConfig {
    fn sql_settings(&self) -> std::result::Result<Vec<(String, String)>, String> {
        Ok(Vec::new())
    }
}

pub type ConfigOf<C> = <<<C as crate::config::CompilerCtx>::Model as query_data_model::OrbitQueryModel>::Settings as BackendSettings>::Config;

impl BackendSettings for DuckDbSettings {
    type Config = DuckDbConfig;

    fn config(&self, _: &Input, _: &Node, _: &QueryPlan) -> Result<DuckDbConfig> {
        Ok(DuckDbConfig)
    }
}

impl BackendSettings for QuerySettings {
    type Config = QueryConfig;

    fn config(&self, input: &Input, node: &Node, plan: &QueryPlan) -> Result<QueryConfig> {
        resolve(self, input, node, plan)
    }
}

fn resolve(
    settings: &QuerySettings,
    input: &Input,
    node: &Node,
    plan: &QueryPlan,
) -> Result<QueryConfig> {
    let query_type: &str = input.query_type.into();
    let mut config = settings.resolve(query_type);

    let Node::Query(query) = node;
    let derived = &mut config.compiler_derived;
    derived.null_in_is_unknown = input.has_negation();
    visit_queries(query, &mut |query| {
        derived.enable_materialized_cte |= query.ctes.iter().any(|cte| cte.materialized);
        visit_relations(&query.from, &mut |relation| {
            derived.final_scan |= matches!(relation, TableRef::Scan { final_: true, .. });
        });
        if !query.ctes.is_empty() {
            derived.use_index_for_in_with_subqueries_max_values =
                Some(IN_SUBQUERY_INDEX_MAX_VALUES);
        }
        Ok(())
    })?;

    if plan.relations().len() >= 3 {
        config.compiler_derived.join_order_algorithm = Some("dpsize".into());
    }
    if plan.is_point_lookup() && config.use_query_cache == Some(true) {
        config.use_query_cache = Some(false);
    }
    if input.query_type == QueryType::PathFinding {
        if config.max_execution_time.is_none()
            || config.max_execution_time > Some(PATHFINDING_EXECUTION_TIME_CEILING_SECONDS)
        {
            config.max_execution_time = Some(PATHFINDING_EXECUTION_TIME_CEILING_SECONDS);
        }
        if config.max_memory_usage.is_none()
            || config.max_memory_usage > Some(PATHFINDING_MEMORY_CEILING_BYTES)
        {
            config.max_memory_usage = Some(PATHFINDING_MEMORY_CEILING_BYTES);
        }
    }
    Ok(config)
}
