use query_data_model::GitLabPolicy;
use std::collections::HashSet;

use serde_json::Value;

use crate::ast::visit::{visit_queries, visit_relations};
use crate::ast::{Expr, Function, Node, Op, Query, TableRef};
use crate::error::{QueryError, Result};
use crate::types::SecurityContext;
use orbit_utils::traversal_path::TraversalPath;

pub fn verify(
    node: &Node,
    ctx: &SecurityContext,
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
) -> Result<()> {
    let Node::Query(q) = node;
    visit_queries(q, &mut |query| check_query(query, ctx, model))
}

fn check_query(
    q: &Query,
    ctx: &SecurityContext,
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
) -> Result<()> {
    let mut error = None;
    visit_relations(&q.from, &mut |relation| {
        if error.is_some() {
            return;
        }
        if let TableRef::Scan { table, alias, .. } = relation {
            if table.is_empty() {
                return;
            }
            let Some(columns) = model.table_path_columns(table) else {
                error = Some(QueryError::Security(format!(
                    "post-check failed: unresolved table '{table}'"
                )));
                return;
            };
            for column in columns {
                let access_level = column
                    .entity
                    .and_then(|entity| model.query_authorization().required_access_level(entity))
                    .unwrap_or(ontology::RequiredRole::Reporter.as_access_level());
                let eligible = EligiblePaths {
                    prefixes: ctx.prefix_paths_at_least(access_level),
                    exacts: model
                        .table_internal_visibility(table)
                        .into_iter()
                        .flat_map(|visibility| ctx.exact_paths_for(visibility, access_level))
                        .map(TraversalPath::as_str)
                        .collect(),
                };
                if !has_valid_path_filter(q.where_clause.as_ref(), alias, &column.name, &eligible) {
                    error = Some(QueryError::Security(format!(
                        "post-check failed: column '{alias}.{}' missing valid traversal_path filter at access level {access_level}",
                        column.name
                    )));
                    break;
                }
            }
        }
    });
    error.map_or(Ok(()), Err)
}

struct EligiblePaths<'a> {
    prefixes: Vec<&'a TraversalPath>,
    exacts: HashSet<&'a str>,
}

fn has_valid_path_filter(
    expr: Option<&Expr>,
    alias: &str,
    column: &str,
    eligible: &EligiblePaths,
) -> bool {
    let Some(expr) = expr else { return false };
    match expr {
        Expr::Literal(Value::Bool(false))
        | Expr::Param {
            value: Value::Bool(false),
            ..
        } => true,
        Expr::BinaryOp {
            op: Op::And,
            left,
            right,
        } => {
            has_valid_path_filter(Some(left), alias, column, eligible)
                || has_valid_path_filter(Some(right), alias, column, eligible)
        }
        Expr::BinaryOp {
            op: Op::Or,
            left,
            right,
        } => {
            has_valid_path_filter(Some(left), alias, column, eligible)
                && has_valid_path_filter(Some(right), alias, column, eligible)
        }
        Expr::FuncCall {
            name: Function::StartsWith,
            args,
        } => {
            let [
                Expr::Column {
                    table,
                    column: actual,
                },
                path,
            ] = args.as_slice()
            else {
                return false;
            };
            if table != alias || actual != column {
                return false;
            }
            match path {
                Expr::Literal(Value::String(path))
                | Expr::Param {
                    value: Value::String(path),
                    ..
                } => eligible
                    .prefixes
                    .iter()
                    .any(|authorized| path.starts_with(authorized.as_str())),
                _ => false,
            }
        }
        Expr::BinaryOp {
            op: Op::In,
            left,
            right,
        } => {
            let (
                Expr::Column {
                    table,
                    column: actual,
                },
                Expr::Param {
                    value: Value::Array(values),
                    ..
                },
            ) = (left.as_ref(), right.as_ref())
            else {
                return false;
            };
            table == alias
                && actual == column
                && values.iter().all(|value| {
                    value
                        .as_str()
                        .is_some_and(|path| eligible.exacts.contains(path))
                })
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, LazyLock};

    use crate::ast::{SelectExpr, TableRef};
    use crate::constants::TRAVERSAL_PATH_COLUMN;
    use query_data_model::ClickHouseDataModel;

    fn model() -> &'static ClickHouseDataModel {
        static MODEL: LazyLock<ClickHouseDataModel> = LazyLock::new(|| {
            ClickHouseDataModel::derive(
                Arc::new(ontology::Ontology::load_embedded().unwrap()),
                crate::testkit::query_settings(),
            )
            .unwrap()
        });
        &MODEL
    }

    fn derive_model(ontology: ontology::Ontology) -> ClickHouseDataModel {
        ClickHouseDataModel::derive(Arc::new(ontology), crate::testkit::query_settings()).unwrap()
    }

    fn apply_security(node: &mut Node, context: &SecurityContext, model: &ClickHouseDataModel) {
        crate::passes::security::apply_security_context(node, context, model).unwrap();
    }

    fn check(node: &Node, context: &SecurityContext, model: &ClickHouseDataModel) -> Result<()> {
        verify(node, context, model)
    }
    fn project_query(where_clause: Option<Expr>) -> Node {
        Node::Query(Box::new(Query {
            select: vec![SelectExpr {
                expr: Expr::col("p", "id"),
                alias: None,
            }],
            from: TableRef::scan("gl_project", "p"),
            where_clause,
            limit: Some(10),
            ..Default::default()
        }))
    }

    #[test]
    // unit-test: the check must reject an unfiltered scan in each of 12 AST positions (lambda, IN operand, nested CTE, table union); lowering never leaves one unfiltered, so the rejection side is unreachable from queries
    fn security_injection_and_check_cover_nested_query_positions() {
        use crate::ast::{Cte, JoinType, OrderExpr};

        let context = SecurityContext::new(42, vec!["42/43/".into()]).unwrap();
        for position in [
            "select",
            "where",
            "group",
            "order",
            "limit_by",
            "join",
            "in_operand",
            "lambda",
            "nested_cte",
            "union",
            "derived",
            "table_union",
        ] {
            let inner = Query {
                select: vec![SelectExpr::col("protected", "id")],
                from: TableRef::scan("gl_project", "protected"),
                ..Default::default()
            };
            let scalar = Expr::Scalar(Box::new(inner.clone()));
            let mut query = Query {
                select: vec![SelectExpr::new(Expr::int(1), "result")],
                ..Default::default()
            };
            match position {
                "select" => query.select = vec![SelectExpr::new(scalar, "result")],
                "where" => query.where_clause = Some(Expr::eq(scalar, Expr::int(1))),
                "group" => query.group_by.push(scalar),
                "order" => query.order_by.push(OrderExpr::asc(scalar)),
                "limit_by" => query.limit_by = Some((1, vec![scalar])),
                "join" => {
                    query.from = TableRef::join(
                        JoinType::Inner,
                        TableRef::subquery(Query::default(), "outer"),
                        TableRef::subquery(Query::default(), "other"),
                        Expr::eq(scalar, Expr::int(1)),
                    )
                }
                "in_operand" => {
                    query.where_clause = Some(Expr::InSelect {
                        expr: Box::new(scalar),
                        query: Box::new(Query {
                            from: TableRef::subquery(Query::default(), "lookup"),
                            ..Default::default()
                        }),
                    })
                }
                "lambda" => {
                    query.select = vec![SelectExpr::new(
                        Expr::func(
                            Function::ArrayMap,
                            vec![
                                Expr::lambda("x", scalar),
                                Expr::func(Function::Array, vec![Expr::int(1)]),
                            ],
                        ),
                        "result",
                    )]
                }
                "nested_cte" => query.ctes.push(Cte::new(
                    "outer_cte",
                    Query {
                        ctes: vec![Cte::new("inner_cte", inner)],
                        from: TableRef::cte("inner_cte", "nested"),
                        ..Default::default()
                    },
                )),
                "union" => query.union_all.push(inner),
                "derived" => query.from = TableRef::subquery(inner, "derived"),
                "table_union" => query.from = TableRef::union_all(vec![inner], "arms"),
                _ => unreachable!(),
            }
            let outer_predicate = query.where_clause.clone();
            let mut node = Node::Query(Box::new(query));
            assert!(check(&node, &context, model()).is_err(), "{position}");
            apply_security(&mut node, &context, model());
            check(&node, &context, model()).unwrap_or_else(|error| panic!("{position}: {error}"));
            let Node::Query(query) = &node;
            if outer_predicate.is_none() {
                assert!(query.where_clause.is_none(), "{position}");
            }
            let mut protected_scans = 0;
            visit_queries(query, &mut |query| {
                if matches!(&query.from, TableRef::Scan { alias, .. } if alias == "protected") {
                    protected_scans += 1;
                    assert_eq!(
                        query.where_clause,
                        Some(Expr::func(
                            Function::StartsWith,
                            vec![
                                Expr::col("protected", "traversal_path"),
                                Expr::string("42/43/")
                            ],
                        )),
                        "{position}"
                    );
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(protected_scans, 1, "{position}");
        }
    }

    #[test]
    // unit-test: a correct injector never emits OR true, NOT, = false, a parent prefix, or swapped StartsWith arguments, so these bypass shapes exist only as hand-built predicates
    fn rejects_path_filters_that_do_not_restrict_every_result() {
        let context = SecurityContext::new(42, vec!["42/43/".into()]).unwrap();
        let column = Expr::col("p", TRAVERSAL_PATH_COLUMN);
        let starts_with = |left, right| Expr::func(Function::StartsWith, vec![left, right]);
        let authorized = starts_with(column.clone(), Expr::string("42/43/"));
        let condition = Expr::eq(Expr::col("p", "id"), Expr::int(1));
        for (predicate, valid) in [
            (
                Expr::binary(Op::Or, authorized.clone(), Expr::lit(true)),
                false,
            ),
            (Expr::unary(Op::Not, authorized.clone()), false),
            (Expr::eq(authorized.clone(), Expr::lit(false)), false),
            (
                Expr::binary(Op::Or, authorized.clone(), condition.clone()),
                false,
            ),
            (starts_with(column.clone(), Expr::string("42/")), false),
            (starts_with(Expr::string("42/43/"), column), false),
            (
                Expr::binary(Op::Or, authorized.clone(), Expr::and(authorized, condition)),
                true,
            ),
        ] {
            let node = project_query(Some(predicate));
            assert_eq!(check(&node, &context, model()).is_ok(), valid, "{node:?}");
        }
    }

    #[test]
    // unit-test: the check must reject a hand-built IN predicate that lists a path outside the context, or an exact path used as a prefix; the injector never emits either
    fn exact_paths_are_checked_by_equality_not_prefix() {
        let context = SecurityContext::new_with_roles(
            1,
            vec![
                crate::AuthorizedPath::exact(
                    "1/100/",
                    20,
                    vec![ontology::InternalVisibility::Project],
                ),
                crate::AuthorizedPath::exact(
                    "1/101/",
                    20,
                    vec![ontology::InternalVisibility::Project],
                ),
            ],
        )
        .unwrap();
        let in_list = |paths: &[&str]| {
            Expr::binary(
                Op::In,
                Expr::col("p", TRAVERSAL_PATH_COLUMN),
                Expr::Param {
                    data_type: crate::ast::SqlType::String.to_array(),
                    value: serde_json::json!(paths),
                },
            )
        };
        let starts_with = |path: &str| {
            Expr::func(
                Function::StartsWith,
                vec![Expr::col("p", TRAVERSAL_PATH_COLUMN), Expr::string(path)],
            )
        };

        for (predicate, valid) in [
            (in_list(&["1/100/", "1/101/"]), true),
            (in_list(&["1/100/", "1/100/5/"]), false),
            (in_list(&["1/102/"]), false),
            (starts_with("1/100/"), false),
        ] {
            let node = project_query(Some(predicate));
            assert_eq!(check(&node, &context, model()).is_ok(), valid, "{node:?}");
        }

        let mut node = project_query(None);
        apply_security(&mut node, &context, model());
        assert!(check(&node, &context, model()).is_ok());
    }

    #[test]
    // unit-test: pins that an exact grant opens only tables in its scopes: a Group-only grant must leave gl_project closed, and the check must reject an IN list on a table the grant does not scope
    fn exact_paths_open_only_tables_in_their_scope() {
        let context = SecurityContext::new_with_roles(
            1,
            vec![crate::AuthorizedPath::exact(
                "1/100/",
                20,
                vec![ontology::InternalVisibility::Group],
            )],
        )
        .unwrap();
        let in_list = Expr::binary(
            Op::In,
            Expr::col("p", TRAVERSAL_PATH_COLUMN),
            Expr::Param {
                data_type: crate::ast::SqlType::String.to_array(),
                value: serde_json::json!(["1/100/"]),
            },
        );
        assert!(check(&project_query(Some(in_list)), &context, model()).is_err());

        let mut node = project_query(None);
        apply_security(&mut node, &context, model());
        assert!(!format!("{node:?}").contains("1/100/"));
        assert!(check(&node, &context, model()).is_ok());
    }

    #[test]
    // unit-test: restrict rejects an entity whose role floor no path meets, so a compiled query never carries the false path filter that injection emits for an empty path set
    fn accepts_bool_false_as_dead_alias_filter() {
        use crate::ast::Op;
        let ctx = SecurityContext::new(1, vec!["1/".into()]).unwrap();
        let dead = Expr::param(crate::ast::SqlType::Bool, false);
        let node = project_query(Some(Expr::binary(Op::And, dead, Expr::lit(true))));
        assert!(check(&node, &ctx, model()).is_ok());
    }

    #[test]
    // unit-test: needs a scan whose filter uses a Reporter path on a SecurityManager table; the injector never emits that, so only a hand-built AST on a synthetic ontology reaches it
    fn rejects_reporter_path_for_security_manager_table() {
        let context = SecurityContext::new(1, vec!["1/100/".into()]).unwrap();
        let model = derive_model(
            ontology::Ontology::new()
                .with_nodes(["Vulnerability"])
                .with_redaction("Vulnerability", "vulnerability", "id")
                .with_redaction_role("Vulnerability", ontology::RequiredRole::SecurityManager),
        );
        let node = Node::Query(Box::new(Query {
            from: TableRef::scan("gl_vulnerability", "v"),
            where_clause: Some(Expr::func(
                Function::StartsWith,
                vec![
                    Expr::col("v", TRAVERSAL_PATH_COLUMN),
                    Expr::string("1/100/"),
                ],
            )),
            ..Default::default()
        }));

        let error = check(&node, &context, &model).unwrap_err();
        assert!(error.to_string().contains("access level 25"));
    }

    #[test]
    // unit-test: checks the t2_traversal_path floor of a denormalized join against a wrong-role path; no shipped edge table has a role floor above the default, and the injector never emits a wrong path
    fn validates_role_floor_for_denormalized_join() {
        let context = SecurityContext::new(1, vec!["1/100/".into()]).unwrap();
        let model = derive_model(
            ontology::Ontology::load_embedded()
                .unwrap()
                .with_redaction_role("MergeRequest", ontology::RequiredRole::SecurityManager)
                .with_denormalized_join(
                    "reviewer_project",
                    &[
                        ("REVIEWER", "User", "MergeRequest", false),
                        ("IN_PROJECT", "MergeRequest", "Project", true),
                    ],
                ),
        );
        let node = Node::Query(Box::new(Query {
            from: TableRef::scan("gl_denorm_reviewer_project", "d"),
            where_clause: Some(Expr::func(
                Function::StartsWith,
                vec![
                    Expr::col("d", TRAVERSAL_PATH_COLUMN),
                    Expr::string("1/100/"),
                ],
            )),
            ..Default::default()
        }));

        let error = check(&node, &context, &model).unwrap_err();
        assert!(error.to_string().contains("d.t2_traversal_path"));
        assert!(error.to_string().contains("access level 25"));
    }

    #[test]
    // unit-test: col = false is not a dead-alias filter; the injector never emits it, so this bypass attempt exists only as a hand-built predicate
    fn rejects_bool_false_nested_inside_comparison() {
        use crate::ast::Op;
        let ctx = SecurityContext::new(1, vec!["1/".into()]).unwrap();
        let eq_false = Expr::binary(
            Op::Eq,
            Expr::col("p", "archived"),
            Expr::param(crate::ast::SqlType::Bool, false),
        );
        let node = project_query(Some(eq_false));
        let err = check(&node, &ctx, model()).unwrap_err();
        assert!(
            err.to_string()
                .contains("missing valid traversal_path filter"),
            "CheckPass must still require a startsWith for alias 'p'; got: {err}"
        );
    }

    #[test]
    // unit-test: false OR true must not pass as a dead-alias filter; the injector never emits it, so this bypass attempt exists only as a hand-built predicate
    fn rejects_bool_false_ored_with_true() {
        use crate::ast::Op;
        let ctx = SecurityContext::new(1, vec!["1/".into()]).unwrap();
        let or_expr = Expr::binary(
            Op::Or,
            Expr::param(crate::ast::SqlType::Bool, false),
            Expr::lit(true),
        );
        let node = project_query(Some(or_expr));
        let err = check(&node, &ctx, model()).unwrap_err();
        assert!(
            err.to_string()
                .contains("missing valid traversal_path filter"),
            "OR-ed Bool(false) must not satisfy the post-check; got: {err}"
        );
    }

    #[test]
    // unit-test: an AND chain with col = false and no StartsWith must be rejected; the injector always adds StartsWith, so the shape exists only as a hand-built predicate
    fn rejects_and_chain_with_col_eq_false_and_no_starts_with() {
        use crate::ast::Op;
        let ctx = SecurityContext::new(1, vec!["1/".into()]).unwrap();
        let where_expr = Expr::binary(
            Op::And,
            Expr::binary(
                Op::Eq,
                Expr::col("p", "archived"),
                Expr::param(crate::ast::SqlType::Bool, false),
            ),
            Expr::binary(Op::Gt, Expr::col("p", "id"), Expr::lit(0)),
        );
        let node = project_query(Some(where_expr));
        let err = check(&node, &ctx, model()).unwrap_err();
        assert!(
            err.to_string()
                .contains("missing valid traversal_path filter"),
            "col = false is NOT a dead conjunct — check must still require startsWith, got: {err}"
        );
    }

    #[test]
    // unit-test: an unknown gl_* or versioned table name must fail closed; lowering only emits tables from the data model, so no query scans an unknown one
    fn rejects_unknown_graph_tables() {
        let ctx = SecurityContext::new(1, vec!["1/".into()]).unwrap();
        for table in ["gl_unknown", "v42_gl_unknown"] {
            let node = Node::Query(Box::new(Query {
                from: TableRef::scan(table, "unknown"),
                ..Default::default()
            }));
            let error = check(&node, &ctx, model()).unwrap_err();
            assert!(error.to_string().contains(table));
        }
    }
}
