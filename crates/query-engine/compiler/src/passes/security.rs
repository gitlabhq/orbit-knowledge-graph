//! Security filter injection for multi-tenant isolation.
//!
//! Injects traversal_path filters on all node table scans.
//! The org_id is encoded as the first segment of each path, validated at construction.
//!
//! Path filtering strategy:
//! - 1 path: `startsWith(path)`
//! - 2+ paths: `startsWith(p1) OR startsWith(p2) OR ...`
//!
//! # Per-entity role scoping
//!
//! Each entity's ontology can declare a `required_role`. Before injecting
//! the `startsWith` predicate for an alias we look up the entity attached
//! to that alias's physical table and drop any traversal path where the
//! user's access level is below the entity's `required_access_level`.
//!
//! This closes the aggregation-query oracle where a Reporter-only user
//! could count or binary-search properties on a higher-privilege entity
//! (e.g. Vulnerability) by pairing a Project `group_by` with a Vulnerability
//! target. The target entity's scan is filtered down to zero paths
//! (producing a Bool(false) predicate) and the aggregation counts nothing.
use std::sync::OnceLock;

use regex::Regex;

use serde_json::Value;

use crate::ast::visit::{visit_queries_mut, visit_relations};
use crate::ast::{Expr, Function, Node, TableRef};
use crate::constants::{GL_TABLE_PREFIX, TRAVERSAL_PATH_COLUMN};
use crate::error::Result;
use crate::input::QueryType;
pub use crate::types::SecurityContext;
use orbit_utils::traversal_path::{TraversalPath, TraversalPathTrie};

static GRAPH_TABLE_PATTERN: OnceLock<Regex> = OnceLock::new();

pub fn apply_security_context(
    node: &mut Node,
    ctx: &SecurityContext,
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
) -> Result<()> {
    apply_security_context_for_query(node, ctx, model, None)
}

pub fn apply_security_context_for_query(
    node: &mut Node,
    ctx: &SecurityContext,
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
    query_type: Option<QueryType>,
) -> Result<()> {
    // An entirely empty security context is treated as a fail-closed bug:
    // the caller forgot to populate traversal paths. Emitting `Bool(false)`
    // here would silently return empty results, which is indistinguishable
    // from "user has no namespaces" and obscures the root cause. Note that
    // this differs from a role-mismatch empty-path set for a specific
    // alias — in that case the user has paths, just none at the required
    // role, and returning zero rows for the protected entity is the
    // intended behavior.
    if ctx.traversal_paths.is_empty() && !super::internal_visibility::is_active(ctx) {
        return Err(crate::error::QueryError::Security(
            "security context has no traversal_path entries; refusing to compile \
             because every gl_* alias would fall back to Bool(false) and hide \
             the underlying auth misconfiguration"
                .into(),
        ));
    }
    let Node::Query(query) = node;
    visit_queries_mut(query, &mut |query| {
        let mut aliased_tables = Vec::new();
        visit_relations(&query.from, &mut |relation| {
            if let TableRef::Scan { table, alias, .. } = relation {
                let graph_table_pattern = GRAPH_TABLE_PATTERN.get_or_init(|| {
                    Regex::new(&format!(
                        r"^(?:v\d+_)?{}.+$",
                        regex::escape(GL_TABLE_PREFIX)
                    ))
                    .expect("valid regex")
                });
                if graph_table_pattern.is_match(table) && model.table_has_path_columns(table) {
                    aliased_tables.push((alias.clone(), table.clone()));
                }
            }
        });
        let security_conditions = aliased_tables.iter().map(|(alias, table)| {
            let min_role = model.table_minimum_access_level(table);
            let eligible = ctx.paths_at_least(min_role);
            let member_filter = build_path_filter(alias, &eligible);
            super::internal_visibility::widen_filter_for_table(
                ctx,
                query_type,
                alias,
                table,
                min_role,
                member_filter,
            )
        });
        query.where_clause = Expr::and_all(
            security_conditions
                .map(Some)
                .chain(std::iter::once(query.where_clause.take())),
        );
        Ok(())
    })
}

fn build_path_filter(alias: &str, paths: &[&TraversalPath]) -> Expr {
    let starts_with = |path: &str| {
        Expr::func(
            Function::StartsWith,
            vec![Expr::col(alias, TRAVERSAL_PATH_COLUMN), Expr::string(path)],
        )
    };
    match paths.len() {
        0 => Expr::Literal(Value::Bool(false)),
        1 => starts_with(paths[0].as_str()),
        _ => {
            let collapsed = TraversalPathTrie::from_paths(paths).to_minimal_prefixes();
            if let [path] = collapsed.as_slice() {
                return starts_with(path.as_str());
            }
            Expr::or_all(
                collapsed
                    .iter()
                    .map(|path| Some(starts_with(path.as_str()))),
            )
            .expect("paths is non-empty")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::AuthorizedPath;
    use crate::ast::Op;
    use crate::ast::visit::visit_expressions;
    use orbit_utils::traversal_path::TraversalPath;
    use serde_json::Value;

    #[test]
    // unit-test: SecurityContext constructors validate JWT claims (malformed paths, overflowing ids, empty role lists); fixtures and scenarios only build valid contexts, and a bad one fails the harness, not the compiler
    fn security_context_validates_paths_and_roles() {
        assert!(SecurityContext::new(1, vec!["1/".into()]).is_ok());
        assert!(SecurityContext::new(1, vec!["1/2/3/".into()]).is_ok());
        assert!(SecurityContext::new(42, vec!["42/100/".into()]).is_ok());

        assert!(SecurityContext::new(1, vec!["42/".into()]).is_ok());
        assert!(SecurityContext::new(99, vec!["1/2/3/".into()]).is_ok());

        assert!(SecurityContext::new(1, vec!["1/2/3".into()]).is_err());
        assert!(SecurityContext::new(1, vec!["".into()]).is_err());
        assert!(SecurityContext::new(1, vec!["abc/".into()]).is_err());
        assert!(SecurityContext::new(1, vec!["1/abc/2/".into()]).is_err());
        assert!(SecurityContext::new(1, vec!["99999999999999999999999999999/".into()]).is_err());
        assert!(SecurityContext::new(1, vec!["-1/".into()]).is_err());

        let context = SecurityContext::new_with_roles(
            1,
            vec![
                AuthorizedPath::new("1/100/", 20),
                AuthorizedPath::new("1/101/", 30),
            ],
        )
        .unwrap();
        assert_eq!(context.paths_at_least(20), vec!["1/100/", "1/101/"]);
        assert_eq!(context.paths_at_least(30), vec!["1/101/"]);
        assert!(context.paths_at_least(50).is_empty());
        assert!(
            SecurityContext::new_with_roles(
                1,
                vec![AuthorizedPath::with_access_levels("1/100/", vec![])]
            )
            .is_err()
        );
    }

    #[test]
    // unit-test: pins that 1000 paths build an OR tree of depth 11 and that an empty set is literal false; the explain view flattens OR, and restrict rejects a query before an empty set can reach injection
    fn path_filters_cover_empty_single_multiple_and_large_sets() {
        assert!(matches!(
            build_path_filter("v", &[]),
            Expr::Literal(Value::Bool(false))
        ));
        assert!(matches!(
            build_path_filter("u", &[&TraversalPath::from("42/43/")]),
            Expr::FuncCall {
                name: Function::StartsWith,
                ..
            }
        ));

        let expr = build_path_filter(
            "u",
            &[
                &TraversalPath::from("1/2/4/"),
                &TraversalPath::from("1/2/5/"),
            ],
        );
        assert!(matches!(expr, Expr::BinaryOp { op: Op::Or, .. }));
        let mut paths = starts_with_paths_for_alias(&expr, "u");
        paths.sort();
        assert_eq!(paths, ["1/2/4/", "1/2/5/"]);

        let paths: Vec<TraversalPath> = (0..1000u64)
            .map(|i| TraversalPath::from(format!("1/{i}/")))
            .collect();
        let refs: Vec<&TraversalPath> = paths.iter().collect();
        let expr = build_path_filter("e", &refs);
        let debug = format!("{expr:?}");
        assert!(!debug.contains("arrayExists"));
        assert!(debug.contains("StartsWith"));
        assert!(or_depth(&expr) <= 11, "OR tree is too deep: {debug}");
    }

    fn or_depth(expr: &Expr) -> usize {
        match expr {
            Expr::BinaryOp {
                op: Op::Or,
                left,
                right,
            } => 1 + or_depth(left).max(or_depth(right)),
            _ => 1,
        }
    }

    fn starts_with_paths_for_alias(expr: &Expr, alias: &str) -> Vec<String> {
        let mut paths = Vec::new();
        visit_expressions(expr, &mut |expr| {
            if let Expr::FuncCall { name, args } = expr
                && *name == Function::StartsWith
                && let [
                    Expr::Column { table, column },
                    Expr::Param {
                        value: Value::String(path),
                        ..
                    },
                ] = args.as_slice()
                && table == alias
                && column == TRAVERSAL_PATH_COLUMN
            {
                paths.push(path.clone());
            }
            Ok(())
        })
        .unwrap();
        paths
    }
}
