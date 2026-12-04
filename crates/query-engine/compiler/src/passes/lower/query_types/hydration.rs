use ontology::constants::*;

use crate::ast::*;
use crate::error::{QueryError, Result};

use super::Emitted;
use crate::passes::lower::predicates::output_value;
use crate::passes::lower::sql::{deleted_false, latest_row_dedup};
use crate::passes::plan::predicates::{Column, OutputValue};
use crate::passes::plan::query_types::hydration::HydrationPathFilter;
use crate::passes::plan::{Hydration, HydrationNodePlan, Plan};

use orbit_utils::traversal_path::TraversalPath;

pub(crate) fn emit(plan: &Plan<Hydration>) -> Result<Emitted> {
    Ok(Emitted::new(emit_hydration(&plan.operation.nodes)?))
}

pub fn emit_hydration(nodes: &[HydrationNodePlan]) -> Result<Node> {
    let mut arms = nodes.iter().map(emit_arm);
    let mut first = arms
        .next()
        .ok_or_else(|| QueryError::Lowering("hydration requires at least one node".into()))?;
    for arm in arms {
        first.union_all.push(arm);
    }
    Ok(Node::Query(Box::new(first)))
}

fn emit_arm(node: &HydrationNodePlan) -> Query {
    let alias = &node.alias;
    let pk = &node.id_property;

    let json_expr = if node.columns.is_empty() {
        Expr::string("{}")
    } else {
        let map_args: Vec<Expr> = node
            .columns
            .iter()
            .flat_map(|col| {
                let value = OutputValue::property(&node.null_as_epoch, Column::new(alias, col));
                [
                    Expr::string(col),
                    Expr::func(Function::ToString, vec![output_value(&value)]),
                ]
            })
            .collect();
        Expr::func(
            Function::ToJson,
            vec![Expr::func(Function::Object, map_args)],
        )
    };

    let mut scan_where = Vec::new();

    let path_filter = match &node.path_filter {
        Some(HydrationPathFilter::PrefixUnion(paths)) => or_starts_with(alias, paths),
        Some(HydrationPathFilter::PrefixSet(paths)) => Some(array_exists_starts_with(alias, paths)),
        None => None,
    };
    if let Some(tp_filter) = path_filter {
        scan_where.push(tp_filter);
    }

    if let Some(id_filter) = Expr::col_in(
        alias,
        pk,
        SqlType::Int64,
        node.node_ids
            .iter()
            .map(|id| serde_json::Value::Number((*id).into()))
            .collect(),
    ) {
        scan_where.push(id_filter);
    }

    let mut inner_select = vec![
        SelectExpr::col(alias, pk),
        SelectExpr::col(alias, DELETED_COLUMN),
    ];
    for col in &node.columns {
        if col != pk && col != DELETED_COLUMN {
            inner_select.push(SelectExpr::col(alias, col));
        }
    }
    let (order_by, limit_by) = latest_row_dedup(alias, &node.sort_key);
    let keys = Query {
        select: inner_select,
        from: TableRef::scan(&node.table, alias),
        where_clause: Expr::conjoin(scan_where),
        order_by,
        limit_by,
        ..Default::default()
    };
    Query {
        select: vec![
            SelectExpr::new(Expr::col(alias, pk), format!("{alias}_{pk}")),
            SelectExpr::new(Expr::string(&node.entity), format!("{alias}_entity_type")),
            SelectExpr::new(json_expr, format!("{alias}_props")),
        ],
        from: TableRef::subquery(keys, alias),
        where_clause: Some(deleted_false(alias)),
        ..Default::default()
    }
}

fn or_starts_with(alias: &str, paths: &[TraversalPath]) -> Option<Expr> {
    Expr::or_all(paths.iter().map(|tp| Some(starts_with_path(alias, tp))))
}

fn starts_with_path(alias: &str, tp: &TraversalPath) -> Expr {
    Expr::func(
        Function::StartsWith,
        vec![
            Expr::col(alias, TRAVERSAL_PATH_COLUMN),
            Expr::string(tp.as_str()),
        ],
    )
}

fn array_exists_starts_with(alias: &str, paths: &[TraversalPath]) -> Expr {
    let lambda_param = "_orbit_path";
    Expr::func(
        Function::ArrayExists,
        vec![
            Expr::lambda(
                lambda_param,
                Expr::func(
                    Function::StartsWith,
                    vec![
                        Expr::col(alias, TRAVERSAL_PATH_COLUMN),
                        Expr::ident(lambda_param),
                    ],
                ),
            ),
            Expr::param(
                SqlType::String.to_array(),
                serde_json::Value::Array(
                    paths
                        .iter()
                        .map(|p| serde_json::Value::String(p.as_str().to_string()))
                        .collect(),
                ),
            ),
        ],
    )
}
