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
                if *name == Function::DictGetOrDefault {
                    let (
                        Expr::Literal(Value::String(dict_name)),
                        Expr::Literal(Value::String(attr_name)),
                    ) = (&args[0], &args[1])
                    else {
                        self.error = Some(
                            "dictGetOrDefault requires constant string literals for dictionary and attribute names".into(),
                        );
                        return String::new();
                    };
                    let dict_lit = orbit_utils::clickhouse::quote_sql_literal(dict_name);
                    let attr_lit = orbit_utils::clickhouse::quote_sql_literal(attr_name);
                    let key_sql = self.emit_expr(&args[2]);
                    let default_sql = self.emit_expr(&args[3]);
                    return format!(
                        "{}({dict_lit}, {attr_lit}, {key_sql}, {default_sql})",
                        function_name(*name)
                    );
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
        Function::DictGetOrDefault => "dictGetOrDefault",
        Function::BitAnd => "bitAnd",
        Function::ToInt64 => "toInt64",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    // unit-test: pins that equal values share one placeholder and that numbering follows first use; param_count shows the total but no YAML assertion exposes placeholder numbering order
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
}
