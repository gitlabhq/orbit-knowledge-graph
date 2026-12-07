use std::collections::{BTreeSet, HashMap, HashSet};

use orbit_server_config::QueryConfig;
use query_data_model::OrbitQueryModel;

use crate::ast::visit::{visit_expressions, visit_queries, visit_relations};
use crate::ast::{Expr, Node, Op, Query, TableRef};
use crate::error::Result;
use crate::input::{Input, QueryType};
use crate::passes::plan::QueryPlan;

const PATHFINDING_EXECUTION_TIME_CEILING_SECONDS: u64 = 15;
const PATHFINDING_MEMORY_CEILING_BYTES: u64 = 15 * 1024 * 1024 * 1024;

const IN_SUBQUERY_INDEX_MAX_VALUES: u64 = 1_000_000;

pub fn resolve(
    input: &Input,
    node: &Node,
    plan: &QueryPlan,
    model: &(impl OrbitQueryModel + ?Sized),
) -> Result<QueryConfig> {
    let query_type: &str = input.query_type.into();
    let mut config = orbit_server_config::query::for_query_type(query_type);

    let Node::Query(query) = node;
    config.compiler_derived.ignore_data_skipping_indices = keyed_bloom_indexes(query, model)?;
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

fn keyed_bloom_indexes(
    query: &Query,
    model: &(impl OrbitQueryModel + ?Sized),
) -> Result<Vec<String>> {
    let mut indexes = BTreeSet::new();
    visit_queries(query, &mut |query| {
        let mut tables = HashMap::new();
        visit_relations(&query.from, &mut |relation| {
            if let TableRef::Scan { table, alias, .. } = relation {
                tables.insert(alias.as_str(), table.as_str());
            }
        });
        let Some(condition) = &query.where_clause else {
            return Ok(());
        };
        let mut constrained = HashSet::new();
        let mut bounded = HashSet::new();
        visit_expressions(condition, &mut |expression| {
            match expression {
                Expr::Column { table, column } => {
                    constrained.insert((table.as_str(), column.as_str()));
                }
                Expr::BinaryOp {
                    op: Op::Ge,
                    left,
                    right,
                } if matches!(right.as_ref(), Expr::Scalar(_)) => {
                    if let Expr::Column { table, column } = left.as_ref() {
                        bounded.insert((table.as_str(), column.as_str()));
                    }
                }
                _ => {}
            }
            Ok(())
        })?;
        visit_expressions(condition, &mut |expression| {
            if let Expr::InSubquery { expr, .. } = expression
                && let Expr::Column {
                    table: alias,
                    column,
                } = expr.as_ref()
                && bounded.contains(&(alias.as_str(), column.as_str()))
                && let Some(table) = tables.get(alias.as_str())
                && let Some(key) = model.table_sort_key(table)
                && let Some(position) = key.iter().position(|key| key == column)
                && key[..position]
                    .iter()
                    .all(|key| constrained.contains(&(alias.as_str(), key.as_str())))
                && let Some(index) = model.table_bloom_index(table, column)
            {
                indexes.insert(index.to_string());
            }
            Ok(())
        })
    })?;
    Ok(indexes.into_iter().collect())
}
