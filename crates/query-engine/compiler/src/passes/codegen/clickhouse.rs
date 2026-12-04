use orbit_server_config::QueryConfig;

use crate::ast::{Cte, Expr, Function, Node, Op, Query, SqlType, TableRef, TextMatch};
use crate::error::Result;
use crate::passes::result_contract::ResultContext;
use serde_json::Value;
use std::collections::HashMap;

use super::{ParamValue, ParameterizedQuery, SqlDialect};
use orbit_utils::query_types::ParamBindings;

pub fn codegen(
    ast: &Node,
    result_context: ResultContext,
    query_config: QueryConfig,
) -> Result<ParameterizedQuery> {
    let mut ctx = Context::new();
    let Node::Query(q) = ast;
    let mut sql = ctx.emit_query(q)?;
    if let Some(error) = ctx.error {
        return Err(crate::error::QueryError::Codegen(error));
    }

    let settings = query_config
        .to_clickhouse_settings()
        .map_err(crate::error::QueryError::Codegen)?;
    if !settings.is_empty() {
        let clause: Vec<String> = settings.iter().map(|(k, v)| format!("{k} = {v}")).collect();
        sql.push_str(&format!(" SETTINGS {}", clause.join(", ")));
    }

    Ok(ParameterizedQuery {
        sql,
        params: ctx.params.into_map(),
        result_context,
        query_config,
        dialect: SqlDialect::ClickHouse,
    })
}

pub type CteStatement = (String, String, HashMap<String, ParamValue>);

pub fn cte_statements(ast: &Node) -> Result<Vec<CteStatement>> {
    let Node::Query(query) = ast;
    query
        .ctes
        .iter()
        .map(|cte| {
            let statement = Query {
                ctes: query
                    .ctes
                    .iter()
                    .filter(|other| other.name != cte.name)
                    .cloned()
                    .collect(),
                ..(*cte.query).clone()
            };
            let mut ctx = Context::new();
            let sql = ctx.emit_query(&statement)?;
            Ok((cte.name.clone(), sql, ctx.params.into_map()))
        })
        .collect()
}

/// # Trust boundary
///
/// This function bypasses the compiler security pipeline (`apply_security_context`,
/// `security_check`, `result_contract`). It must only be used for trusted, internally
/// constructed ASTs (e.g. schema version management DDL/DML), never for
/// user-supplied query input.
pub fn emit_simple_query(node: &Node) -> Result<(String, HashMap<String, ParamValue>)> {
    let mut ctx = Context::new();
    let Node::Query(q) = node;
    let sql = ctx.emit_query(q)?;
    if let Some(error) = ctx.error {
        return Err(crate::error::QueryError::Codegen(error));
    }
    Ok((sql, ctx.params.into_map()))
}

struct Context {
    params: ParamBindings,
    error: Option<String>,
}

impl Context {
    fn new() -> Self {
        Self {
            params: ParamBindings::default(),
            error: None,
        }
    }

    fn emit_query(&mut self, q: &Query) -> Result<String> {
        let mut parts = Vec::new();

        if !q.ctes.is_empty() {
            parts.push(self.emit_ctes(&q.ctes)?);
        }

        parts.push(self.emit_query_body(q)?);

        Ok(parts.join(" "))
    }

    fn emit_ctes(&mut self, ctes: &[Cte]) -> Result<String> {
        let cte_parts: Vec<String> = ctes
            .iter()
            .map(|cte| {
                let inner = self.emit_query(&cte.query)?;
                if cte.materialized {
                    Ok(format!("{} AS MATERIALIZED ({})", cte.name, inner))
                } else {
                    Ok(format!("{} AS ({})", cte.name, inner))
                }
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(format!("WITH {}", cte_parts.join(", ")))
    }

    fn emit_query_body(&mut self, q: &Query) -> Result<String> {
        let mut parts = Vec::new();

        let select_items: Vec<_> = q
            .select
            .iter()
            .map(|sel| {
                let expr = self.emit_expr(&sel.expr);
                match &sel.alias {
                    Some(alias) => format!("{expr} AS {alias}"),
                    None => expr,
                }
            })
            .collect();
        let keyword = if q.distinct {
            "SELECT DISTINCT"
        } else {
            "SELECT"
        };
        parts.push(format!("{keyword} {}", select_items.join(", ")));

        let from = self.emit_table_ref(&q.from)?;
        parts.push(format!("FROM {from}"));

        if let Some(w) = &q.where_clause {
            parts.push(format!("WHERE {}", self.emit_expr(w)));
        }

        if !q.group_by.is_empty() {
            let groups: Vec<_> = q.group_by.iter().map(|g| self.emit_expr(g)).collect();
            parts.push(format!("GROUP BY {}", groups.join(", ")));
        }

        for union_q in &q.union_all {
            let arm = self.emit_query(union_q)?;
            parts.push(if union_q.ctes.is_empty() {
                format!("UNION ALL {arm}")
            } else {
                format!("UNION ALL ({arm})")
            });
        }

        // ClickHouse binds a trailing ORDER BY / LIMIT to the last branch of an
        // unparenthesized UNION ALL, not the whole union. Wrap so they apply
        // to the combined result.
        if !q.union_all.is_empty()
            && (q.limit.is_some()
                || q.offset.is_some()
                || q.limit_by.is_some()
                || !q.order_by.is_empty())
        {
            let body = std::mem::take(&mut parts).join(" ");
            parts.push(format!("SELECT * FROM ({body})"));
        }

        if !q.order_by.is_empty() {
            let orders: Vec<_> = q
                .order_by
                .iter()
                .map(|o| {
                    let dir = if o.desc { "DESC" } else { "ASC" };
                    format!("{} {dir}", self.emit_expr(&o.expr))
                })
                .collect();
            parts.push(format!("ORDER BY {}", orders.join(", ")));
        }

        if let Some((n, ref cols)) = q.limit_by {
            let cols: Vec<_> = cols.iter().map(|c| self.emit_expr(c)).collect();
            parts.push(format!("LIMIT {n} BY {}", cols.join(", ")));
        }

        if let Some(limit) = q.limit {
            parts.push(format!("LIMIT {limit}"));
        }

        if let Some(offset) = q.offset {
            parts.push(format!("OFFSET {offset}"));
        }

        Ok(parts.join(" "))
    }

    fn emit_expr(&mut self, e: &Expr) -> String {
        match e {
            Expr::Column { table, column } => format!("{table}.{column}"),
            Expr::Identifier(name) => name.clone(),
            Expr::EmptyTupleArray(fields) => format!(
                "CAST([], 'Array(Tuple({}))')",
                fields
                    .iter()
                    .map(|field| orbit_utils::clickhouse::type_name(*field))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Expr::Literal(v) => self.emit_literal(v),
            Expr::Param { data_type, value } => self.emit_param(*data_type, value),
            Expr::FuncCall { name, args } => {
                if !name.accepts_arity(args.len()) {
                    self.error = Some(format!("{name} does not accept {} arguments", args.len()));
                    return String::new();
                }
                let name = function_name(*name);
                let args: Vec<_> = args.iter().map(|a| self.emit_expr(a)).collect();
                format!("{}({})", name, args.join(", "))
            }
            Expr::TimeBucket { unit, value } => {
                use crate::input::TruncateUnit;
                let function = match unit {
                    TruncateUnit::Minute => "toStartOfMinute",
                    TruncateUnit::Hour => "toStartOfHour",
                    TruncateUnit::Day => "toStartOfDay",
                    TruncateUnit::Week => "toStartOfWeek",
                    TruncateUnit::Month => "toStartOfMonth",
                    TruncateUnit::Quarter => "toStartOfQuarter",
                    TruncateUnit::Year => "toStartOfYear",
                };
                let bucket = format!("{function}({})", self.emit_expr(value));
                if matches!(unit, TruncateUnit::Minute | TruncateUnit::Hour) {
                    format!("toDateTime64({bucket}, 0)")
                } else {
                    format!("toDate32({bucket})")
                }
            }
            Expr::TextSearch { mode, value, query } => {
                let (value, query) = (self.emit_expr(value), self.emit_expr(query));
                match mode {
                    TextMatch::Contains => format!("multiSearchAny({value}, [{query}])"),
                    TextMatch::TokenMatch => format!("hasToken({value}, {query})"),
                    TextMatch::AllTokens => format!("hasAllTokens({value}, {query})"),
                    TextMatch::AnyTokens => format!("hasAnyTokens({value}, {query})"),
                }
            }
            Expr::Aggregate {
                function,
                argument,
                distinct,
                condition,
            } => {
                if let Err(error) =
                    super::validate_aggregate(*function, argument.as_deref(), *distinct)
                {
                    self.error = Some(error);
                    return String::new();
                }
                let base = match function {
                    crate::input::AggFunction::Count => "count",
                    crate::input::AggFunction::Sum => "sum",
                    crate::input::AggFunction::Avg => "avg",
                    crate::input::AggFunction::Min => "min",
                    crate::input::AggFunction::Max => "max",
                    crate::input::AggFunction::Collect => "groupArray",
                };
                let name = if *distinct || condition.is_some() {
                    format!(
                        "{base}{}{}",
                        if *distinct { "Distinct" } else { "" },
                        if condition.is_some() { "If" } else { "" }
                    )
                } else if base == "groupArray" {
                    base.into()
                } else {
                    base.to_uppercase()
                };
                let mut args: Vec<_> = argument.iter().map(|value| self.emit_expr(value)).collect();
                if let Some(condition) = condition {
                    args.push(self.emit_expr(condition));
                }
                format!("{name}({})", args.join(", "))
            }
            Expr::Lambda { param, body } => {
                let body = self.emit_expr(body);
                format!("{param} -> {body}")
            }
            Expr::BinaryOp { op, left, right } => {
                let l = self.emit_expr(left);
                let r = self.emit_expr(right);
                if *op == Op::In {
                    format!("{l} IN {r}")
                } else {
                    format!("({l} {op} {r})")
                }
            }
            Expr::UnaryOp { op, expr } => {
                let e = self.emit_expr(expr);
                if *op == Op::IsNull || *op == Op::IsNotNull {
                    format!("({e} {op})")
                } else {
                    format!("({op} {e})")
                }
            }
            Expr::InSubquery {
                expr,
                cte_name,
                columns,
            } => {
                let e = self.emit_expr(expr);
                format!("{e} IN (SELECT {} FROM {cte_name})", columns.join(", "))
            }
            Expr::InSelect { expr, query } => {
                let e = self.emit_expr(expr);
                let q = self
                    .emit_query(query)
                    .expect("inline narrow subquery must not fail");
                format!("{e} IN ({q})")
            }
            Expr::Scalar(query) => {
                let q = self
                    .emit_query(query)
                    .expect("scalar subquery must not fail");
                format!("({q})")
            }
            Expr::Star => "*".to_string(),
        }
    }

    fn emit_param(&mut self, data_type: SqlType, v: &Value) -> String {
        let type_name = orbit_utils::clickhouse::type_name(data_type);
        match v {
            Value::Null => "NULL".into(),
            Value::Array(_) if matches!(data_type, SqlType::Array(_)) => {
                let name = self.params.intern(data_type, v);
                format!("{{{name}:{type_name}}}")
            }
            Value::Array(arr) => {
                let placeholders: Vec<_> = arr
                    .iter()
                    .map(|item| {
                        let name = self.params.intern(data_type, item);
                        format!("{{{name}:{type_name}}}")
                    })
                    .collect();
                format!("({})", placeholders.join(", "))
            }
            _ => {
                let name = self.params.intern(data_type, v);
                format!("{{{name}:{type_name}}}")
            }
        }
    }

    fn emit_literal(&mut self, v: &Value) -> String {
        match v {
            Value::Null => "NULL".into(),
            Value::Array(arr) => {
                let placeholders: Vec<_> = arr
                    .iter()
                    .map(|item| self.emit_param(SqlType::from_value(item), item))
                    .collect();
                format!("({})", placeholders.join(", "))
            }
            _ => self.emit_param(SqlType::from_value(v), v),
        }
    }

    fn emit_table_ref(&mut self, t: &TableRef) -> Result<String> {
        match t {
            TableRef::Scan {
                table,
                alias,
                final_,
                ..
            } => {
                if *final_ {
                    Ok(format!("{table} AS {alias} FINAL"))
                } else {
                    Ok(format!("{table} AS {alias}"))
                }
            }
            TableRef::Cte { name, alias } => Ok(format!("{name} AS {alias}")),
            TableRef::Join {
                join_type,
                left,
                right,
                on,
            } => {
                let left_sql = self.emit_table_ref(left)?;
                let right_sql = self.emit_table_ref(right)?;
                let on_expr = self.emit_expr(on);
                Ok(format!(
                    "{left_sql} {join_type} JOIN {right_sql} ON {on_expr}"
                ))
            }
            TableRef::Union { queries, alias } => {
                let union_parts: Vec<String> = queries
                    .iter()
                    .map(|q| self.emit_query(q))
                    .collect::<Result<_>>()?;
                Ok(format!("({}) AS {alias}", union_parts.join(" UNION ALL ")))
            }
            TableRef::Subquery { query, alias } => {
                let inner_sql = self.emit_query(query)?;
                Ok(format!("({inner_sql}) AS {alias}"))
            }
        }
    }
}

pub(crate) fn function_name(function: Function) -> &'static str {
    match function {
        Function::StartsWith => "startsWith",
        Function::EndsWith => "endsWith",
        Function::Lower => "lower",
        Function::ToString => "toString",
        Function::ToJson => "toJSONString",
        Function::Object => "map",
        Function::If => "if",
        Function::Coalesce => "coalesce",
        Function::NullIf => "nullIf",
        Function::ByteLength => "length",
        Function::Substring => "substringUTF8",
        Function::Concat => "concat",
        Function::Array => "array",
        Function::Tuple => "tuple",
        Function::ArrayConcat => "arrayConcat",
        Function::ArrayReverse => "arrayReverse",
        Function::ArrayContains => "has",
        Function::ArrayContainsAny => "hasAny",
        Function::ArrayFilter => "arrayFilter",
        Function::ArrayMap => "arrayMap",
        Function::ArrayExists => "arrayExists",
        Function::Unnest => "arrayJoin",
        Function::TupleElement => "tupleElement",
        Function::ArgMaxOrNull => "argMaxOrNull",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{JoinType, OrderExpr, SelectExpr};

    fn empty_ctx() -> ResultContext {
        ResultContext::new()
    }

    #[test]
    // unit-test: exact emitter SQL and param binding for a hand-built AST baseline
    fn simple_select() {
        let q = Query {
            select: vec![
                SelectExpr {
                    expr: Expr::col("n", "id"),
                    alias: Some("node_id".into()),
                },
                SelectExpr {
                    expr: Expr::col("n", "label"),
                    alias: Some("node_type".into()),
                },
            ],
            from: TableRef::scan("nodes", "n"),
            where_clause: Some(Expr::eq(Expr::col("n", "label"), Expr::lit("User"))),
            limit: Some(10),
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            result.sql,
            "SELECT n.id AS node_id, n.label AS node_type FROM nodes AS n WHERE (n.label = {p0:String}) LIMIT 10"
        );
        assert_eq!(
            result.params.get("p0").map(|p| &p.value),
            Some(&Value::from("User"))
        );
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn with_join() {
        let q = Query {
            select: vec![
                SelectExpr {
                    expr: Expr::col("n", "id"),
                    alias: Some("node_id".into()),
                },
                SelectExpr {
                    expr: Expr::col("e", "label"),
                    alias: Some("rel_type".into()),
                },
            ],
            from: TableRef::join(
                JoinType::Inner,
                TableRef::scan("nodes", "n"),
                TableRef::scan("edges", "e"),
                Expr::eq(Expr::col("n", "id"), Expr::col("e", "source_id")),
            ),
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            result.sql,
            "SELECT n.id AS node_id, e.label AS rel_type FROM nodes AS n INNER JOIN edges AS e ON (n.id = e.source_id)"
        );
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn aggregation() {
        let q = Query {
            select: vec![
                SelectExpr {
                    expr: Expr::col("n", "label"),
                    alias: Some("type".into()),
                },
                SelectExpr {
                    expr: Expr::aggregate(
                        crate::input::AggFunction::Count,
                        Some(Expr::col("n", "id")),
                    ),
                    alias: Some("count".into()),
                },
            ],
            from: TableRef::scan("nodes", "n"),
            group_by: vec![Expr::col("n", "label")],
            order_by: vec![OrderExpr {
                expr: Expr::aggregate(crate::input::AggFunction::Count, Some(Expr::col("n", "id"))),
                desc: true,
            }],
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            result.sql,
            "SELECT n.label AS type, COUNT(n.id) AS count FROM nodes AS n GROUP BY n.label ORDER BY COUNT(n.id) DESC"
        );
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn in_operator() {
        let q = Query {
            select: vec![SelectExpr {
                expr: Expr::col("n", "id"),
                alias: None,
            }],
            from: TableRef::scan("nodes", "n"),
            where_clause: Some(Expr::binary(
                Op::In,
                Expr::col("n", "label"),
                Expr::lit(Value::Array(vec![
                    Value::from("User"),
                    Value::from("Project"),
                    Value::from("Group"),
                ])),
            )),
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            result.sql,
            "SELECT n.id FROM nodes AS n WHERE n.label IN ({p0:String}, {p1:String}, {p2:String})"
        );
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn and_or_conditions() {
        let q = Query {
            select: vec![SelectExpr {
                expr: Expr::col("n", "id"),
                alias: None,
            }],
            from: TableRef::scan("nodes", "n"),
            where_clause: Expr::and_all([
                Some(Expr::eq(Expr::col("n", "label"), Expr::lit("User"))),
                Expr::or_all([
                    Some(Expr::binary(
                        Op::Gt,
                        Expr::col("n", "created_at"),
                        Expr::lit("2024-01-01"),
                    )),
                    Some(Expr::unary(Op::IsNull, Expr::col("n", "deleted_at"))),
                ]),
            ]),
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            result.sql,
            "SELECT n.id FROM nodes AS n WHERE ((n.label = {p0:String}) AND ((n.created_at > {p1:String}) OR (n.deleted_at IS NULL)))"
        );
    }

    #[test]
    // unit-test: param dedup and numbering invariant of Context
    fn param_interning() {
        let mut ctx = Context::new();
        let array = Value::Array(vec![Value::from("1/2/"), Value::from("1/3/")]);
        let array_type = SqlType::Array(crate::ast::ScalarType::String);

        assert_eq!(ctx.emit_literal(&Value::from("dup")), "{p0:String}");
        assert_eq!(ctx.emit_literal(&Value::from("dup")), "{p0:String}");
        assert_eq!(ctx.emit_literal(&Value::from("other")), "{p1:String}");
        assert_eq!(ctx.emit_param(array_type, &array), "{p2:Array(String)}");
        assert_eq!(ctx.emit_param(array_type, &array), "{p2:Array(String)}");
        assert_eq!(
            ctx.emit_param(
                SqlType::Timestamp {
                    precision: 6,
                    timezone: Some(crate::ast::TimeZone::Utc)
                },
                &Value::from("dup")
            ),
            "{p3:DateTime64(6, 'UTC')}"
        );
        assert_eq!(ctx.params.into_map().len(), 4);
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn unary_ops() {
        let mut ctx = Context::new();

        assert_eq!(
            ctx.emit_expr(&Expr::unary(Op::IsNull, Expr::col("t", "deleted_at"))),
            "(t.deleted_at IS NULL)"
        );
        assert_eq!(
            ctx.emit_expr(&Expr::unary(Op::Not, Expr::col("t", "active"))),
            "(NOT t.active)"
        );
    }

    #[test]
    // unit-test: col_in binds one Array(String) param vs scalar eq; param type invariant of the emitter
    fn edge_type_filter() {
        let q = Query {
            select: vec![SelectExpr::new(Expr::col("u", "id"), "id")],
            from: TableRef::join(
                JoinType::Inner,
                TableRef::scan("gl_user", "u"),
                TableRef::scan("gl_edge", "e"),
                Expr::and(
                    Expr::eq(Expr::col("u", "id"), Expr::col("e", "source")),
                    Expr::eq(
                        Expr::col("e", "relationship_kind"),
                        Expr::string("AUTHORED"),
                    ),
                ),
            ),
            ..Default::default()
        };
        let r = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert!(
            r.sql.contains("e.relationship_kind = {p0:String}"),
            "{}",
            r.sql
        );
        assert_eq!(
            r.params.get("p0").map(|p| &p.value),
            Some(&Value::String("AUTHORED".into()))
        );

        let type_filter = Expr::col_in(
            "e",
            "relationship_kind",
            SqlType::String,
            vec![
                Value::String("AUTHORED".into()),
                Value::String("CONTAINS".into()),
            ],
        )
        .unwrap();
        let q = Query {
            select: vec![SelectExpr::new(Expr::col("u", "id"), "id")],
            from: TableRef::join(
                JoinType::Inner,
                TableRef::scan("gl_user", "u"),
                TableRef::scan("gl_edge", "e"),
                Expr::and(
                    Expr::eq(Expr::col("u", "id"), Expr::col("e", "source")),
                    type_filter,
                ),
            ),
            ..Default::default()
        };
        let r = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert!(
            r.sql.contains("e.relationship_kind IN {p0:Array(String)}"),
            "{}",
            r.sql
        );
        assert_eq!(r.params.len(), 1);
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn subquery_in_from() {
        let inner = Query {
            select: vec![
                SelectExpr::new(Expr::col("p", "id"), "id"),
                SelectExpr::new(Expr::col("p", "name"), "name"),
            ],
            from: TableRef::scan("gl_project", "p"),
            where_clause: Some(Expr::eq(Expr::col("p", "name"), Expr::lit("test"))),
            ..Default::default()
        };

        let outer = Query {
            select: vec![SelectExpr::new(Expr::col("sub", "id"), "id")],
            from: TableRef::subquery(inner, "sub"),
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(outer)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert!(result.sql.contains("(SELECT"));
        assert!(result.sql.contains(") AS sub"));
        assert!(result.sql.contains("gl_project AS p"));
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn union_all_in_top_level_query() {
        let q = Query {
            select: vec![SelectExpr::new(Expr::col("u", "id"), "id")],
            from: TableRef::scan("gl_user", "u"),
            union_all: vec![Query {
                select: vec![SelectExpr::new(Expr::col("p", "id"), "id")],
                from: TableRef::scan("gl_project", "p"),
                ..Default::default()
            }],
            limit: Some(10),
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            result.sql,
            "SELECT * FROM (SELECT u.id AS id FROM gl_user AS u UNION ALL \
             SELECT p.id AS id FROM gl_project AS p) LIMIT 10"
        );
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn scan_final() {
        let q = Query {
            select: vec![SelectExpr::new(Expr::col("t", "id"), "id")],
            from: TableRef::scan_final("gl_schema_versions", "t"),
            ..Default::default()
        };

        let result = codegen(
            &Node::Query(Box::new(q)),
            empty_ctx(),
            QueryConfig::default(),
        )
        .unwrap();
        assert_eq!(
            result.sql,
            "SELECT t.id AS id FROM gl_schema_versions AS t FINAL"
        );
    }

    #[test]
    // unit-test: SETTINGS clause placement with use_query_cache/ttl, which no fixture can configure
    fn query_settings_emitted_after_limit() {
        let q = Query {
            select: vec![SelectExpr {
                expr: Expr::col("n", "id"),
                alias: None,
            }],
            from: TableRef::scan("nodes", "n"),
            limit: Some(100),
            ..Default::default()
        };

        let cfg = QueryConfig {
            use_query_cache: Some(true),
            query_cache_ttl: Some(60),
            ..QueryConfig::default()
        };
        let result = codegen(&Node::Query(Box::new(q)), empty_ctx(), cfg).unwrap();
        assert!(
            result.sql.contains("LIMIT 100 SETTINGS"),
            "SETTINGS should come after LIMIT: {}",
            result.sql,
        );
        assert!(result.sql.contains("use_query_cache = 1"), "{}", result.sql);
        assert!(
            result.sql.contains("query_cache_ttl = 60"),
            "{}",
            result.sql
        );
    }

    #[test]
    // unit-test: exact ClickHouse SQL text for this AST shape; fixtures only check substrings of whole compiled queries
    fn compiler_derived_settings_reach_the_settings_clause() {
        let q = Query {
            select: vec![SelectExpr {
                expr: Expr::col("n", "id"),
                alias: None,
            }],
            from: TableRef::scan_final("nodes", "n"),
            ..Default::default()
        };
        let mut config = QueryConfig::default();
        config.compiler_derived.final_scan = true;
        config
            .compiler_derived
            .use_index_for_in_with_subqueries_max_values = Some(100_000);

        let result = codegen(&Node::Query(Box::new(q)), empty_ctx(), config).unwrap();
        assert!(
            result
                .sql
                .contains("optimize_move_to_prewhere_if_final = 1"),
            "{}",
            result.sql
        );
        assert!(
            result
                .sql
                .contains("use_index_for_in_with_subqueries_max_values = 100000"),
            "{}",
            result.sql
        );
    }
}
