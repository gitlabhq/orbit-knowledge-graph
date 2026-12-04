pub mod clickhouse;
pub mod ddl;
pub mod duckdb;

use orbit_server_config::QueryConfig;

use crate::ast::Node;
use crate::input::{Input, QueryType};
use crate::passes::hydrate::HydrationPlan;
use crate::passes::result_contract::ResultContext;
pub use orbit_utils::query_types::ParamValue;
use std::collections::HashMap;
use std::sync::LazyLock;

pub use clickhouse::codegen;

fn validate_aggregate(
    function: crate::input::AggFunction,
    argument: Option<&crate::ast::Expr>,
    distinct: bool,
) -> Result<(), String> {
    if argument.is_none() && (distinct || function != crate::input::AggFunction::Count) {
        let qualifier = if distinct { "distinct " } else { "" };
        return Err(format!("{qualifier}{function} requires an argument"));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SqlDialect {
    #[default]
    ClickHouse,
    DuckDb,
}

#[derive(Debug, Clone)]
pub struct ParameterizedQuery {
    pub sql: String,
    pub params: HashMap<String, ParamValue>,
    pub result_context: ResultContext,
    pub query_config: QueryConfig,
    pub dialect: SqlDialect,
}

#[derive(Debug, Clone)]
pub struct CompiledQueryContext {
    pub query_type: QueryType,
    pub ast: Node,
    pub base: ParameterizedQuery,
    pub hydration: HydrationPlan,
    pub input: Input,
    pub has_virtual_columns: bool,
}

impl ParameterizedQuery {
    pub fn render(&self) -> String {
        match self.dialect {
            SqlDialect::ClickHouse => {
                static CH_RE: LazyLock<regex::Regex> =
                    LazyLock::new(|| regex::Regex::new(r"\{(\w+):[^}]+\}").expect("valid regex"));
                CH_RE
                    .replace_all(&self.sql, |caps: &regex::Captures| {
                        let name = &caps[1];
                        match self.params.get(name) {
                            Some(param) => param.render_clickhouse_literal(),
                            None => caps[0].to_string(),
                        }
                    })
                    .into_owned()
            }
            SqlDialect::DuckDb => {
                static DUCK_RE: LazyLock<regex::Regex> =
                    LazyLock::new(|| regex::Regex::new(r"\$(\d+)").expect("valid regex"));
                DUCK_RE
                    .replace_all(&self.sql, |caps: &regex::Captures| {
                        let key = format!("p{}", &caps[1]);
                        match self.params.get(&key) {
                            Some(param) => duckdb::render_literal(param),
                            None => caps[0].to_string(),
                        }
                    })
                    .into_owned()
            }
        }
    }
}

impl std::fmt::Display for ParameterizedQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.render())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{Expr, Node, Query, SelectExpr, TableRef};

    #[test]
    // unit-test: GQL and the JSON schema reject sum/avg/min/max without an argument before codegen, so the emitters' fail-closed error for an argument-less aggregate is reachable only from a hand-built AST
    fn aggregate_codegen_rejects_missing_arguments_except_row_count() {
        use crate::input::AggFunction;

        for function in [
            AggFunction::Count,
            AggFunction::Sum,
            AggFunction::Avg,
            AggFunction::Min,
            AggFunction::Max,
            AggFunction::Collect,
        ] {
            for distinct in [false, true] {
                for filtered in [false, true] {
                    let ast = Node::Query(Box::new(Query {
                        select: vec![SelectExpr::new(
                            Expr::Aggregate {
                                function,
                                argument: None,
                                distinct,
                                condition: filtered.then(|| Box::new(Expr::col("n", "keep"))),
                            },
                            "result",
                        )],
                        from: TableRef::scan("nodes", "n"),
                        ..Default::default()
                    }));
                    let remote = codegen(&ast, ResultContext::new(), QueryConfig::default());
                    let local = duckdb::codegen(&ast, ResultContext::new());
                    let simple = clickhouse::emit_simple_query(&ast);
                    if function == AggFunction::Count && !distinct {
                        assert!(remote.is_ok());
                        assert!(local.is_ok());
                        assert!(simple.is_ok());
                    } else {
                        for error in [remote.unwrap_err(), local.unwrap_err(), simple.unwrap_err()]
                        {
                            assert!(
                                matches!(error, crate::error::QueryError::Codegen(ref message) if message.contains("requires an argument")),
                                "{error}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    // unit-test: renders every aggregate function x DISTINCT x conditional combination in both dialects and compares the exact text; many combinations, such as DISTINCT conditional avg, have no query form in either frontend
    fn semantic_aggregates_render_arguments_distinctness_and_conditions() {
        use crate::input::AggFunction;

        for (function, plain, conditional, local) in [
            (AggFunction::Count, "COUNT", "countIf", Some("COUNT")),
            (AggFunction::Sum, "SUM", "sumIf", Some("SUM")),
            (AggFunction::Avg, "AVG", "avgIf", Some("AVG")),
            (AggFunction::Min, "MIN", "minIf", Some("MIN")),
            (AggFunction::Max, "MAX", "maxIf", Some("MAX")),
            (AggFunction::Collect, "groupArray", "groupArrayIf", None),
        ] {
            for filtered in [false, true] {
                for distinct in [false, true] {
                    let ast = Node::Query(Box::new(Query {
                        select: vec![SelectExpr::new(
                            Expr::Aggregate {
                                function,
                                argument: Some(Box::new(Expr::col("n", "value"))),
                                distinct,
                                condition: filtered.then(|| Box::new(Expr::col("n", "keep"))),
                            },
                            "result",
                        )],
                        from: TableRef::scan("nodes", "n"),
                        ..Default::default()
                    }));
                    let remote =
                        codegen(&ast, ResultContext::new(), QueryConfig::default()).unwrap();
                    let local_query = duckdb::codegen(&ast, ResultContext::new());
                    let name = if distinct {
                        format!(
                            "{}Distinct{}",
                            conditional.strip_suffix("If").unwrap(),
                            if filtered { "If" } else { "" }
                        )
                    } else if filtered {
                        conditional.into()
                    } else {
                        plain.into()
                    };
                    assert!(
                        remote.sql.starts_with(&format!(
                            "SELECT {name}(n.value{}) AS result",
                            if filtered { ", n.keep" } else { "" }
                        )),
                        "{}",
                        remote.sql
                    );
                    let Some(local) = local else {
                        assert!(
                            local_query
                                .unwrap_err()
                                .to_string()
                                .contains("collect is not supported by the DuckDB backend")
                        );
                        continue;
                    };
                    let aggregate = format!(
                        "SELECT {local}({}n.value){} AS result FROM nodes AS n",
                        if distinct { "DISTINCT " } else { "" },
                        if filtered {
                            " FILTER (WHERE n.keep)"
                        } else {
                            ""
                        }
                    );
                    assert_eq!(local_query.unwrap().sql, aggregate);
                }
            }
        }
    }
}
