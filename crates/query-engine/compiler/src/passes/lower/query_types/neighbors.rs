use ontology::constants::*;

use std::collections::HashMap;

use super::Emitted;
use crate::ast::*;
use crate::constants::*;
use crate::error::Result;
use crate::input::*;
use crate::passes::lower::NodeBinding;
use crate::passes::lower::predicates::output_value;

use crate::passes::lower::sql::{
    dedup_subquery, deleted_false, denorm_tag_expr, edge_table_scan_filtered, filter_to_expr,
    id_list_predicate, id_range_predicate, latest_row_dedup, rel_kind_filter,
};
use crate::passes::plan::predicates::Column;
use crate::passes::plan::query_types::neighbors::{CenterFkArm, RemoteFkArm};
use crate::passes::plan::{EdgeTableConfig, Neighbors, Plan, property_value};

pub(crate) fn emit(plan: &Plan<Neighbors>, input: &Input) -> Result<Emitted> {
    let (ast, binding) = emit_neighbors(plan, input)?;
    let has_fk_arms =
        !plan.operation.center_fk_arms.is_empty() || !plan.operation.remote_fk_arms.is_empty();
    let stable_order = if has_fk_arms || plan.operation.direction == Direction::Both {
        vec![
            OrderExpr::asc(Expr::ident(redaction_id_column(&plan.operation.center))),
            OrderExpr::asc(Expr::ident(neighbor_id_column())),
            OrderExpr::asc(Expr::ident(relationship_type_column())),
            OrderExpr::asc(Expr::ident(neighbor_is_outgoing_column())),
        ]
    } else {
        [
            TRAVERSAL_PATH_COLUMN,
            RELATIONSHIP_KIND_COLUMN,
            SOURCE_ID_COLUMN,
            TARGET_ID_COLUMN,
            SOURCE_KIND_COLUMN,
            TARGET_KIND_COLUMN,
        ]
        .into_iter()
        .map(|column| OrderExpr::asc(Expr::col(neighbor_edge_alias(), column)))
        .collect()
    };
    Ok(Emitted {
        nodes: HashMap::from([(plan.operation.center.clone(), binding)]),
        stable_order,
        ..Emitted::new(ast)
    })
}

#[derive(Clone, Copy)]
enum CenterBound {
    Path,
    Id,
}

fn emit_neighbors(plan: &Plan<Neighbors>, input: &Input) -> Result<(Node, NodeBinding)> {
    let Neighbors {
        center: center_alias,
        direction,
        edge,
        has_non_denorm,
        fused_table,
        final_edge_tables,
        outgoing_kinds,
        incoming_kinds,
        has_edge_outgoing,
        has_edge_incoming,
        incoming_scope_preserving,
        incoming_cross_scope,
        outgoing_scope_preserving,
        outgoing_cross_scope,
        outgoing_neighbor_paths,
        incoming_neighbor_paths,
        center_sort_key,
        center_fk_arms,
        remote_fk_arms,
    } = &plan.operation;
    let direction = *direction;
    let has_non_denorm = *has_non_denorm;
    let has_edge_outgoing = *has_edge_outgoing;
    let has_edge_incoming = *has_edge_incoming;
    let cnp = &plan.nodes[center_alias];
    let center_id = center_alias.to_string();
    let center_entity = cnp.entity.clone().unwrap_or_default();
    let center_table = cnp.table.clone().unwrap_or_default();
    let center_uses_default_pk = cnp.uses_default_pk();
    let center_redaction_col = cnp.redaction_id_column.clone();
    let center_has_tp = cnp.has_traversal_path;
    let center_node_ids = cnp.node_ids.clone();
    let center_filters = cnp.filters.clone();
    let center_id_range = cnp.id_range.clone();
    let edge_alias = neighbor_edge_alias();
    let center_rows = center_rows_cte();
    let center_lookup = |edge: &str, edge_col: &str| Expr::InSelect {
        expr: Box::new(Expr::col(edge, edge_col)),
        query: Box::new(Query {
            select: vec![SelectExpr::col(center_rows, DEFAULT_PRIMARY_KEY)],
            from: TableRef::cte(center_rows, center_rows),
            ..Default::default()
        }),
    };

    let path_lookup = |edge: &str| Expr::InSelect {
        expr: Box::new(Expr::col(edge, TRAVERSAL_PATH_COLUMN)),
        query: Box::new(Query {
            select: vec![SelectExpr::col(center_rows, TRAVERSAL_PATH_COLUMN)],
            from: TableRef::cte(center_rows, center_rows),
            ..Default::default()
        }),
    };

    fn build_center_dedup(
        alias: &str,
        table: &str,
        filters: &[(String, crate::passes::plan::BoundFilter)],
        node_ids: &[i64],
        id_range: Option<&InputIdRange>,
        extra_select: &[&str],
    ) -> (TableRef, Expr) {
        let mut scan_where = Vec::new();
        for (prop, filter) in filters {
            scan_where.push(filter_to_expr(alias, prop, filter));
        }
        if !node_ids.is_empty() {
            scan_where.push(id_list_predicate(alias, DEFAULT_PRIMARY_KEY, node_ids));
        }
        if let Some(range) = id_range {
            scan_where.push(id_range_predicate(alias, range));
        }
        let mut select = vec![
            SelectExpr::col(alias, DEFAULT_PRIMARY_KEY),
            SelectExpr::col(alias, DELETED_COLUMN),
        ];
        for col in extra_select {
            select.push(SelectExpr::col(alias, *col));
        }
        dedup_subquery(alias, table, select, scan_where)
    }

    let order_by = match &input.order_by {
        Some(ob) => {
            let value = output_value(&property_value(
                &plan.nodes,
                &ob.node,
                Column::new(&ob.node, &ob.property),
            ));
            vec![if ob.direction == OrderDirection::Desc {
                OrderExpr::desc(value)
            } else {
                OrderExpr::asc(value)
            }]
        }
        None => vec![],
    };

    let build_arm = |dir: Direction, arm_kinds: &[String], bound: Option<CenterBound>| -> Query {
        let (center_edge_col, center_kind_col, neighbor_id, neighbor_type, is_outgoing) = match dir
        {
            Direction::Outgoing => (
                SOURCE_ID_COLUMN,
                SOURCE_KIND_COLUMN,
                TARGET_ID_COLUMN,
                TARGET_KIND_COLUMN,
                1i64,
            ),
            Direction::Incoming => (
                TARGET_ID_COLUMN,
                TARGET_KIND_COLUMN,
                SOURCE_ID_COLUMN,
                SOURCE_KIND_COLUMN,
                0i64,
            ),
            Direction::Both => unreachable!(),
        };

        let denorm_direction = if dir == Direction::Outgoing {
            query_data_model::DenormalizedDirection::Source
        } else {
            query_data_model::DenormalizedDirection::Target
        };

        let arm_where = |a: &str| -> Vec<Expr> {
            let mut wp = vec![Expr::eq(
                Expr::col(a, center_kind_col),
                Expr::string(&center_entity),
            )];
            if !center_node_ids.is_empty() {
                wp.push(id_list_predicate(a, center_edge_col, &center_node_ids));
            }
            if let Some(f) = rel_kind_filter(a, arm_kinds) {
                wp.push(f);
            }
            match bound {
                Some(CenterBound::Path) => wp.push(path_lookup(a)),
                Some(CenterBound::Id) => wp.push(center_lookup(a, center_edge_col)),
                None => {}
            }
            wp.push(deleted_false(a));
            wp
        };

        let mut where_parts: Vec<Expr> = Vec::new();
        for (_, filter) in &center_filters {
            let Some(property) = filter.property else {
                continue;
            };
            let key = query_data_model::DenormalizedKey {
                property,
                direction: denorm_direction,
            };
            if let Some(facts) = plan.denormalized.get(&key)
                && let Some(expr) = denorm_tag_expr(
                    edge_alias,
                    &facts.edge_column,
                    &facts.tag_key,
                    &filter.filter,
                )
            {
                where_parts.push(expr);
            }
        }

        let mut select = vec![
            SelectExpr::new(Expr::col(edge_alias, neighbor_id), neighbor_id_column()),
            SelectExpr::new(Expr::col(edge_alias, neighbor_type), neighbor_type_column()),
            SelectExpr::new(
                Expr::col(edge_alias, RELATIONSHIP_KIND_COLUMN),
                relationship_type_column(),
            ),
            SelectExpr::new(Expr::int(is_outgoing), neighbor_is_outgoing_column()),
        ];

        let (arm_tables, arm_neighbor_paths) = if dir == Direction::Outgoing {
            (&edge.outgoing_tables, outgoing_neighbor_paths)
        } else {
            (&edge.incoming_tables, incoming_neighbor_paths)
        };
        select.push(SelectExpr::new(
            neighbor_path(edge_alias, neighbor_type, arm_neighbor_paths),
            neighbor_traversal_path_column(),
        ));
        let (mut from, outer_pushed) = edge_table_scan_filtered(
            arm_tables,
            edge_alias,
            |table| final_edge_tables.iter().any(|t| t == table),
            arm_where,
        );
        where_parts.extend(outer_pushed);
        let needs_center_table = !center_uses_default_pk;

        if has_non_denorm {
            let redaction_col = center_redaction_col.as_str();
            let extra: Vec<&str> = if needs_center_table {
                vec![redaction_col]
            } else {
                Vec::new()
            };
            let (center_subq, deleted_filter) = build_center_dedup(
                &center_id,
                &center_table,
                &center_filters,
                &center_node_ids,
                center_id_range.as_ref(),
                &extra,
            );
            from = TableRef::join(
                JoinType::Inner,
                from,
                center_subq,
                Expr::eq(
                    Expr::col(edge_alias, center_edge_col),
                    Expr::col(&center_id, DEFAULT_PRIMARY_KEY),
                ),
            );
            where_parts.push(deleted_filter);
        }

        if center_uses_default_pk {
            select.push(SelectExpr::new(
                Expr::col(edge_alias, center_edge_col),
                redaction_id_column(&center_id),
            ));
        } else {
            if !has_non_denorm {
                from = TableRef::join(
                    JoinType::Inner,
                    from,
                    TableRef::scan_final(&center_table, &center_id),
                    Expr::eq(
                        Expr::col(edge_alias, center_edge_col),
                        Expr::col(&center_id, DEFAULT_PRIMARY_KEY),
                    ),
                );
                where_parts.push(deleted_false(&center_id));
            }
            select.push(SelectExpr::new(
                Expr::col(&center_id, &center_redaction_col),
                redaction_id_column(&center_id),
            ));
            select.push(SelectExpr::new(
                Expr::col(&center_id, DEFAULT_PRIMARY_KEY),
                primary_key_column(&center_id),
            ));
        }
        select.push(SelectExpr::new(
            Expr::string(&center_entity),
            redaction_type_column(&center_id),
        ));

        if center_has_tp {
            select.push(SelectExpr::new(
                Expr::col(edge_alias, TRAVERSAL_PATH_COLUMN),
                traversal_path_column(&center_id),
            ));
        }

        Query {
            select,
            from,
            where_clause: Expr::conjoin(where_parts),
            ..Default::default()
        }
    };

    let build_center_fk_arm = |arms: &[CenterFkArm]| -> Query {
        let src_alias = "_orbit_fk_center";
        let mut scan_where = vec![deleted_false(src_alias)];
        for (prop, filter) in &center_filters {
            scan_where.push(filter_to_expr(src_alias, prop, filter));
        }
        if !center_node_ids.is_empty() {
            scan_where.push(id_list_predicate(
                src_alias,
                DEFAULT_PRIMARY_KEY,
                &center_node_ids,
            ));
        }
        if let Some(range) = &center_id_range {
            scan_where.push(id_range_predicate(src_alias, range));
        }

        let tuples: Vec<Expr> = arms
            .iter()
            .map(|arm| {
                let fk_val = Expr::func(
                    Function::Coalesce,
                    vec![Expr::col(src_alias, &arm.fk_column), Expr::int(0)],
                );
                let disc_flag = match &arm.type_discriminator {
                    Some((col, vals)) => {
                        let cond = discriminator_expr(src_alias, col, vals);
                        Expr::func(Function::If, vec![cond, Expr::int(1), Expr::int(0)])
                    }
                    None => Expr::int(1),
                };
                let nb_tp = if arm.neighbor_uses_center_path && center_has_tp {
                    Expr::col(src_alias, TRAVERSAL_PATH_COLUMN)
                } else {
                    Expr::string("")
                };
                Expr::func(
                    Function::Tuple,
                    vec![
                        fk_val,
                        Expr::string(&arm.neighbor_entity),
                        Expr::string(&arm.relationship),
                        Expr::int(i64::from(arm.is_outgoing)),
                        disc_flag,
                        nb_tp,
                    ],
                )
            })
            .collect();

        let matched = Expr::func(
            Function::ArrayFilter,
            vec![
                Expr::lambda(
                    "_orbit_fk",
                    Expr::and(
                        Expr::binary(
                            Op::Ne,
                            Expr::func(
                                Function::TupleElement,
                                vec![Expr::ident("_orbit_fk"), Expr::int(1)],
                            ),
                            Expr::int(0),
                        ),
                        Expr::eq(
                            Expr::func(
                                Function::TupleElement,
                                vec![Expr::ident("_orbit_fk"), Expr::int(5)],
                            ),
                            Expr::int(1),
                        ),
                    ),
                ),
                Expr::func(Function::Array, tuples),
            ],
        );

        const ROW_COL: &str = "_orbit_fk_row";
        let mut inner_select = vec![
            SelectExpr::new(Expr::func(Function::Unnest, vec![matched]), ROW_COL),
            SelectExpr::new(
                Expr::col(src_alias, &center_redaction_col),
                redaction_id_column(&center_id),
            ),
        ];
        if !center_uses_default_pk {
            inner_select.push(SelectExpr::new(
                Expr::col(src_alias, DEFAULT_PRIMARY_KEY),
                primary_key_column(&center_id),
            ));
        }
        if center_has_tp {
            inner_select.push(SelectExpr::new(
                Expr::col(src_alias, TRAVERSAL_PATH_COLUMN),
                traversal_path_column(&center_id),
            ));
        }

        let inner = Query {
            select: inner_select,
            from: TableRef::scan_final(&center_table, src_alias),
            where_clause: Expr::conjoin(scan_where),
            ..Default::default()
        };

        let outer_alias = "_orbit_fk_unpivoted";
        let te = |n: i64| {
            Expr::func(
                Function::TupleElement,
                vec![Expr::col(outer_alias, ROW_COL), Expr::int(n)],
            )
        };
        let mut select = vec![
            SelectExpr::new(te(1), neighbor_id_column()),
            SelectExpr::new(te(2), neighbor_type_column()),
            SelectExpr::new(te(3), relationship_type_column()),
            SelectExpr::new(te(4), neighbor_is_outgoing_column()),
            SelectExpr::new(te(6), neighbor_traversal_path_column()),
            SelectExpr::col(outer_alias, redaction_id_column(&center_id)),
        ];
        if !center_uses_default_pk {
            select.push(SelectExpr::col(outer_alias, primary_key_column(&center_id)));
        }
        select.push(SelectExpr::new(
            Expr::string(&center_entity),
            redaction_type_column(&center_id),
        ));
        if center_has_tp {
            select.push(SelectExpr::col(
                outer_alias,
                traversal_path_column(&center_id),
            ));
        }

        Query {
            select,
            from: TableRef::subquery(inner, outer_alias),
            ..Default::default()
        }
    };

    let build_remote_fk_arm =
        |arm: &RemoteFkArm, use_center_cte: bool, per_arm_limit: Option<u32>| -> Query {
            let nb_alias = edge_alias;
            let mut where_parts = vec![
                deleted_false(nb_alias),
                Expr::unary(Op::IsNotNull, Expr::col(nb_alias, &arm.fk_column)),
            ];
            if let Some((col, vals)) = &arm.type_discriminator {
                where_parts.push(discriminator_expr(nb_alias, col, vals));
            }
            if use_center_cte {
                if arm.scope_preserving && arm.neighbor_has_tp && center_has_tp {
                    where_parts.push(path_lookup(nb_alias));
                }
                where_parts.push(center_lookup(nb_alias, &arm.fk_column));
            } else if !center_node_ids.is_empty() {
                where_parts.push(id_list_predicate(
                    nb_alias,
                    &arm.fk_column,
                    &center_node_ids,
                ));
            }

            let nb_tp_expr = if arm.neighbor_has_tp {
                Expr::col(nb_alias, TRAVERSAL_PATH_COLUMN)
            } else {
                Expr::string("")
            };
            let center_tp_expr = if arm.neighbor_has_tp {
                Expr::col(nb_alias, TRAVERSAL_PATH_COLUMN)
            } else {
                Expr::string("")
            };

            let mut select = vec![
                SelectExpr::new(
                    Expr::col(nb_alias, DEFAULT_PRIMARY_KEY),
                    neighbor_id_column(),
                ),
                SelectExpr::new(Expr::string(&arm.neighbor_entity), neighbor_type_column()),
                SelectExpr::new(Expr::string(&arm.relationship), relationship_type_column()),
                SelectExpr::new(
                    Expr::int(i64::from(arm.is_outgoing)),
                    neighbor_is_outgoing_column(),
                ),
                SelectExpr::new(nb_tp_expr, neighbor_traversal_path_column()),
                SelectExpr::new(
                    Expr::func(
                        Function::Coalesce,
                        vec![Expr::col(nb_alias, &arm.fk_column), Expr::int(0)],
                    ),
                    redaction_id_column(&center_id),
                ),
            ];
            if !center_uses_default_pk {
                select.push(SelectExpr::new(
                    Expr::func(
                        Function::Coalesce,
                        vec![Expr::col(nb_alias, &arm.fk_column), Expr::int(0)],
                    ),
                    primary_key_column(&center_id),
                ));
            }
            select.push(SelectExpr::new(
                Expr::string(&center_entity),
                redaction_type_column(&center_id),
            ));
            if center_has_tp {
                select.push(SelectExpr::new(
                    center_tp_expr,
                    traversal_path_column(&center_id),
                ));
            }

            let use_two_phase = arm.neighbor_has_tp
                && !arm.neighbor_sort_key.is_empty()
                && (!arm.scope_preserving || arm.fk_column != "project_id")
                && (use_center_cte || !center_node_ids.is_empty());

            let from = if use_two_phase {
                let cand_alias = "_orbit_fk_cand";
                let mut cand_where = vec![
                    deleted_false(cand_alias),
                    Expr::unary(Op::IsNotNull, Expr::col(cand_alias, &arm.fk_column)),
                ];
                if let Some((col, vals)) = &arm.type_discriminator {
                    cand_where.push(discriminator_expr(cand_alias, col, vals));
                }
                if use_center_cte {
                    if arm.scope_preserving && arm.neighbor_has_tp && center_has_tp {
                        cand_where.push(path_lookup(cand_alias));
                    }
                    cand_where.push(center_lookup(cand_alias, &arm.fk_column));
                } else if !center_node_ids.is_empty() {
                    cand_where.push(id_list_predicate(
                        cand_alias,
                        &arm.fk_column,
                        &center_node_ids,
                    ));
                }
                let cand_query = Query {
                    select: arm
                        .neighbor_sort_key
                        .iter()
                        .map(|k| SelectExpr::col(cand_alias, k))
                        .collect(),
                    from: TableRef::scan(&arm.neighbor_table, cand_alias),
                    where_clause: Expr::conjoin(cand_where),
                    ..Default::default()
                };
                let key_expr = if arm.neighbor_sort_key.len() == 1 {
                    Expr::col(nb_alias, &arm.neighbor_sort_key[0])
                } else {
                    Expr::func(
                        Function::Tuple,
                        arm.neighbor_sort_key
                            .iter()
                            .map(|k| Expr::col(nb_alias, k))
                            .collect(),
                    )
                };
                let mut dedup_where = Vec::new();
                if use_center_cte && arm.scope_preserving && arm.neighbor_has_tp && center_has_tp {
                    dedup_where.push(path_lookup(nb_alias));
                }
                dedup_where.push(Expr::InSelect {
                    expr: Box::new(key_expr),
                    query: Box::new(cand_query),
                });
                let (order_by, limit_by) = latest_row_dedup(nb_alias, &arm.neighbor_sort_key);
                TableRef::subquery(
                    Query {
                        select: vec![SelectExpr::star()],
                        from: TableRef::scan(&arm.neighbor_table, nb_alias),
                        where_clause: Expr::conjoin(dedup_where),
                        order_by,
                        limit_by,
                        ..Default::default()
                    },
                    nb_alias,
                )
            } else {
                TableRef::scan_final(&arm.neighbor_table, nb_alias)
            };

            Query {
                select,
                from,
                where_clause: Expr::conjoin(where_parts),
                limit: per_arm_limit,
                ..Default::default()
            }
        };

    let mut uses_center = false;
    let mut query = if let Some(table) = fused_table {
        let mut q = build_fused_both_arm(
            &center_id,
            &center_entity,
            center_has_tp,
            &center_node_ids,
            &center_filters,
            plan,
            edge,
            table,
            edge_alias,
        );
        q.order_by = order_by;
        q.limit = Some(input.limit);
        q
    } else {
        let arms_for = |dir: Direction| -> Vec<(Query, bool)> {
            let (has_edge, all_kinds, carrying, rest) = match dir {
                Direction::Incoming => (
                    has_edge_incoming,
                    incoming_kinds,
                    incoming_scope_preserving,
                    incoming_cross_scope,
                ),
                _ => (
                    has_edge_outgoing,
                    outgoing_kinds,
                    outgoing_scope_preserving,
                    outgoing_cross_scope,
                ),
            };
            if !has_edge {
                return Vec::new();
            }
            if center_node_ids.is_empty() || !center_has_tp {
                return vec![(build_arm(dir, all_kinds, None), false)];
            }
            if carrying.is_empty() {
                let guard = (dir == Direction::Incoming).then_some(CenterBound::Id);
                return vec![(build_arm(dir, all_kinds, guard), guard.is_some())];
            }
            if rest.is_empty() {
                return vec![(build_arm(dir, all_kinds, Some(CenterBound::Path)), true)];
            }
            vec![
                (build_arm(dir, carrying, Some(CenterBound::Path)), true),
                (build_arm(dir, rest, Some(CenterBound::Id)), true),
            ]
        };

        let mut arms: Vec<(Query, bool)> = match direction {
            Direction::Both => {
                [arms_for(Direction::Outgoing), arms_for(Direction::Incoming)].concat()
            }
            dir => arms_for(dir),
        };

        if !center_fk_arms.is_empty() {
            arms.push((build_center_fk_arm(center_fk_arms), false));
        }

        let remote_needs_center_cte = has_non_denorm
            || (center_has_tp
                && !center_node_ids.is_empty()
                && remote_fk_arms
                    .iter()
                    .any(|a| a.scope_preserving && a.neighbor_has_tp));
        let total_arms_estimate = arms.len() + remote_fk_arms.len();
        let per_arm_limit =
            (total_arms_estimate > 1 && input.order_by.is_none()).then_some(input.limit);
        for arm in remote_fk_arms {
            let use_cte = remote_needs_center_cte
                && (has_non_denorm
                    || (arm.scope_preserving && arm.neighbor_has_tp && center_has_tp));
            arms.push((build_remote_fk_arm(arm, use_cte, per_arm_limit), use_cte));
        }

        if arms.is_empty() {
            arms.push((build_arm(Direction::Outgoing, &[], None), false));
        }

        uses_center = arms.iter().any(|(_, used)| *used);
        let mut arm_queries: Vec<Query> = arms.into_iter().map(|(arm, _)| arm).collect();
        let mut first = arm_queries.remove(0);
        if !arm_queries.is_empty() && per_arm_limit.is_some() && first.limit.is_none() {
            first.limit = per_arm_limit;
        }
        first.union_all = arm_queries;
        first.order_by = order_by;
        first.limit = Some(input.limit);
        first
    };

    if uses_center {
        let mut center_where = Vec::new();
        for (prop, filter) in &center_filters {
            center_where.push(filter_to_expr(center_rows, prop, filter));
        }
        if !center_node_ids.is_empty() {
            center_where.push(id_list_predicate(
                center_rows,
                DEFAULT_PRIMARY_KEY,
                &center_node_ids,
            ));
        }
        if let Some(range) = &center_id_range {
            center_where.push(id_range_predicate(center_rows, range));
        }
        let mut cte_select = vec![SelectExpr::col(center_rows, DEFAULT_PRIMARY_KEY)];
        if center_has_tp {
            cte_select.push(SelectExpr::col(center_rows, TRAVERSAL_PATH_COLUMN));
        }
        if has_non_denorm {
            center_where.push(deleted_false(center_rows));
            query.ctes.push(crate::ast::Cte {
                name: center_rows.to_string(),
                query: Box::new(Query {
                    select: cte_select,
                    from: TableRef::scan_final(&center_table, center_rows),
                    where_clause: Expr::conjoin(center_where),
                    ..Default::default()
                }),
                materialized: true,
            });
        } else {
            let (order_by, limit_by) = latest_row_dedup(center_rows, center_sort_key);
            let latest = Query {
                select: vec![SelectExpr::star()],
                from: TableRef::scan(&center_table, center_rows),
                where_clause: Expr::conjoin(center_where),
                order_by,
                limit_by,
                ..Default::default()
            };
            query.ctes.push(crate::ast::Cte {
                name: center_rows.to_string(),
                query: Box::new(Query {
                    select: cte_select,
                    from: TableRef::subquery(latest, center_rows),
                    where_clause: Some(deleted_false(center_rows)),
                    ..Default::default()
                }),
                materialized: true,
            });
        }
    }

    let role_identity = (!has_non_denorm && center_uses_default_pk).then(|| {
        query
            .select
            .iter()
            .find(|select| {
                select.alias.as_deref() == Some(redaction_id_column(center_alias).as_str())
            })
            .expect("neighbors emits its center identity")
            .expr
            .clone()
    });
    Ok((
        Node::Query(Box::new(query)),
        NodeBinding::Projected { role_identity },
    ))
}

fn discriminator_expr(alias: &str, col: &str, vals: &[String]) -> Expr {
    if vals.len() == 1 {
        Expr::eq(Expr::col(alias, col), Expr::string(&vals[0]))
    } else {
        Expr::col_in(
            alias,
            col,
            SqlType::String,
            vals.iter()
                .map(|v| serde_json::Value::String(v.clone()))
                .collect(),
        )
        .unwrap_or_else(|| Expr::param(SqlType::Bool, false))
    }
}

fn neighbor_path(edge_alias: &str, neighbor_type: &str, owned: &[(String, String)]) -> Expr {
    let owned_pair = |(relationship, entity): &(String, String)| {
        Some(Expr::and(
            Expr::eq(
                Expr::col(edge_alias, RELATIONSHIP_KIND_COLUMN),
                Expr::string(relationship),
            ),
            Expr::eq(Expr::col(edge_alias, neighbor_type), Expr::string(entity)),
        ))
    };
    match Expr::or_all(owned.iter().map(owned_pair)) {
        Some(owned) => Expr::func(
            Function::If,
            vec![
                owned,
                Expr::col(edge_alias, TRAVERSAL_PATH_COLUMN),
                Expr::string(""),
            ],
        ),
        None => Expr::string(""),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_fused_both_arm(
    center_id: &str,
    center_entity: &str,
    center_has_tp: bool,
    center_node_ids: &[i64],
    center_filters: &[(String, crate::passes::plan::BoundFilter)],
    plan: &Plan<Neighbors>,
    edge: &EdgeTableConfig,
    edge_table: &str,
    edge_alias: &str,
) -> Query {
    let arm_predicate = |kind_col: &str,
                         id_col: &str,
                         direction: query_data_model::DenormalizedDirection|
     -> Expr {
        let mut parts = vec![Expr::eq(
            Expr::col(edge_alias, kind_col),
            Expr::string(center_entity),
        )];
        if !center_node_ids.is_empty() {
            parts.push(id_list_predicate(edge_alias, id_col, center_node_ids));
        }
        for (_, filter) in center_filters {
            let Some(property) = filter.property else {
                continue;
            };
            let key = query_data_model::DenormalizedKey {
                property,
                direction,
            };
            if let Some(facts) = plan.denormalized.get(&key)
                && let Some(expr) = denorm_tag_expr(
                    edge_alias,
                    &facts.edge_column,
                    &facts.tag_key,
                    &filter.filter,
                )
            {
                parts.push(expr);
            }
        }
        Expr::conjoin(parts).expect("fused arm predicate always has the center-kind conjunct")
    };

    let source_arm = arm_predicate(
        SOURCE_KIND_COLUMN,
        SOURCE_ID_COLUMN,
        query_data_model::DenormalizedDirection::Source,
    );
    let target_arm = arm_predicate(
        TARGET_KIND_COLUMN,
        TARGET_ID_COLUMN,
        query_data_model::DenormalizedDirection::Target,
    );

    let out_tuple = Expr::func(
        Function::Tuple,
        vec![
            source_arm.clone(),
            Expr::int(1),
            Expr::col(edge_alias, TARGET_ID_COLUMN),
            Expr::col(edge_alias, TARGET_KIND_COLUMN),
            Expr::col(edge_alias, SOURCE_ID_COLUMN),
        ],
    );
    let in_tuple = Expr::func(
        Function::Tuple,
        vec![
            target_arm.clone(),
            Expr::int(0),
            Expr::col(edge_alias, SOURCE_ID_COLUMN),
            Expr::col(edge_alias, SOURCE_KIND_COLUMN),
            Expr::col(edge_alias, TARGET_ID_COLUMN),
        ],
    );
    let matched_only = Expr::func(
        Function::ArrayFilter,
        vec![
            Expr::lambda(
                "_orbit_arm",
                Expr::func(
                    Function::TupleElement,
                    vec![Expr::ident("_orbit_arm"), Expr::int(1)],
                ),
            ),
            Expr::func(Function::Array, vec![out_tuple, in_tuple]),
        ],
    );
    let dir_row = Expr::func(Function::Unnest, vec![matched_only]);

    const ROW_COL: &str = "_orbit_arm_row";
    let rel_col = relationship_type_column();
    let tp_col = traversal_path_column(center_id);
    let mut inner_select = vec![
        SelectExpr::new(dir_row, ROW_COL),
        SelectExpr::new(Expr::col(edge_alias, RELATIONSHIP_KIND_COLUMN), rel_col),
    ];
    if center_has_tp {
        inner_select.push(SelectExpr::new(
            Expr::col(edge_alias, TRAVERSAL_PATH_COLUMN),
            tp_col.clone(),
        ));
    }

    let mut where_parts = vec![Expr::binary(Op::Or, source_arm, target_arm)];
    if let Some(ref types) = edge.rel_type_filter
        && let Some(f) = rel_kind_filter(edge_alias, types)
    {
        where_parts.push(f);
    }
    where_parts.push(deleted_false(edge_alias));

    let inner = Query {
        select: inner_select,
        from: TableRef::scan(edge_table, edge_alias),
        where_clause: Expr::conjoin(where_parts),
        ..Default::default()
    };

    let inner_alias = "_orbit_fused";
    let te = |n: i64| {
        Expr::func(
            Function::TupleElement,
            vec![Expr::col(inner_alias, ROW_COL), Expr::int(n)],
        )
    };
    let mut select = vec![
        SelectExpr::new(te(3), neighbor_id_column()),
        SelectExpr::new(te(4), neighbor_type_column()),
        SelectExpr::new(Expr::col(inner_alias, rel_col), rel_col),
        SelectExpr::new(te(2), neighbor_is_outgoing_column()),
        SelectExpr::new(te(5), redaction_id_column(center_id)),
        SelectExpr::new(
            Expr::string(center_entity),
            redaction_type_column(center_id),
        ),
    ];
    if center_has_tp {
        select.push(SelectExpr::new(
            Expr::col(inner_alias, &tp_col),
            tp_col.clone(),
        ));
    }

    Query {
        select,
        from: TableRef::Subquery {
            query: Box::new(inner),
            alias: inner_alias.to_string(),
        },
        ..Default::default()
    }
}
