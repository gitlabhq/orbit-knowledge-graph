use serde_json::Value;

use crate::ast::{Expr, Function, Op};
use crate::constants::TRAVERSAL_PATH_COLUMN;
use crate::input::QueryType;
use crate::types::{DEFAULT_PATH_ACCESS_LEVEL, Realm, SecurityContext};

pub const PATH_VISIBILITY_DICT: &str = "gl_path_visibility_dict";
pub const CAPABILITY_MASK_ATTR: &str = "capability_mask";

pub const CAP_INTERNAL_GROUP: u32 = 1 << 0;
pub const CAP_INTERNAL_PROJECT: u32 = 1 << 1;
pub const CAP_INTERNAL_CODE: u32 = 1 << 2;

pub fn is_active(ctx: &SecurityContext) -> bool {
    ctx.internal_access
        && !ctx.admin
        && matches!(ctx.realm, Some(Realm::SelfManaged | Realm::Dedicated))
}

pub fn capability_bit_for_table(table: &str, query_type: Option<QueryType>) -> Option<u32> {
    let base = strip_version_prefix(table);
    match base {
        "gl_group" => Some(CAP_INTERNAL_GROUP),
        "gl_project" => Some(CAP_INTERNAL_PROJECT),
        "gl_definition" | "gl_file" | "gl_directory" | "gl_commit" | "gl_branch"
        | "gl_imported_symbol" | "gl_code_edge" => {
            if matches!(query_type, Some(QueryType::Aggregation)) {
                None
            } else {
                Some(CAP_INTERNAL_CODE)
            }
        }
        _ => None,
    }
}

pub fn dict_name_for_table(table: &str) -> String {
    let prefix = version_prefix(table);
    format!("{prefix}{PATH_VISIBILITY_DICT}")
}

pub fn sql_predicate_for_table(
    ctx: &SecurityContext,
    table: &str,
    column_expr: &str,
    query_type: Option<QueryType>,
) -> Option<String> {
    if !is_active(ctx) {
        return None;
    }
    let cap_bit = capability_bit_for_table(table, query_type)?;
    let dict = orbit_utils::clickhouse::quote_sql_literal(&dict_name_for_table(table));
    let attr = orbit_utils::clickhouse::quote_sql_literal(CAPABILITY_MASK_ATTR);
    let org_prefix = orbit_utils::clickhouse::quote_sql_literal(&format!("{}/", ctx.org_id));
    Some(format!(
        "(startsWith({column_expr}, {org_prefix}) AND \
         bitAnd(dictGetOrDefault({dict}, {attr}, {column_expr}, toInt64(0)), toInt64({cap_bit})) != 0)"
    ))
}

pub(crate) fn widen_filter_for_table(
    ctx: &SecurityContext,
    query_type: Option<QueryType>,
    alias: &str,
    table: &str,
    required_access_level: u32,
    member_filter: Expr,
) -> Expr {
    if !is_active(ctx) || required_access_level > DEFAULT_PATH_ACCESS_LEVEL {
        return member_filter;
    }
    let Some(cap_bit) = capability_bit_for_table(table, query_type) else {
        return member_filter;
    };
    let internal_pred = build_internal_predicate(ctx, alias, table, cap_bit);
    if matches!(member_filter, Expr::Literal(Value::Bool(false))) {
        internal_pred
    } else {
        Expr::BinaryOp {
            op: Op::Or,
            left: Box::new(member_filter),
            right: Box::new(internal_pred),
        }
    }
}

fn build_internal_predicate(ctx: &SecurityContext, alias: &str, table: &str, cap_bit: u32) -> Expr {
    let col = Expr::col(alias, TRAVERSAL_PATH_COLUMN);
    let org_prefix = Expr::func(
        Function::StartsWith,
        vec![col.clone(), Expr::string(format!("{}/", ctx.org_id))],
    );
    let dict_lookup = Expr::func(
        Function::DictGetOrDefault,
        vec![
            Expr::Literal(Value::String(dict_name_for_table(table))),
            Expr::Literal(Value::String(CAPABILITY_MASK_ATTR.to_string())),
            col,
            Expr::func(Function::ToInt64, vec![Expr::Literal(Value::from(0_u64))]),
        ],
    );
    let cap_check = Expr::BinaryOp {
        op: Op::Ne,
        left: Box::new(Expr::func(
            Function::BitAnd,
            vec![
                dict_lookup,
                Expr::func(
                    Function::ToInt64,
                    vec![Expr::Literal(Value::from(u64::from(cap_bit)))],
                ),
            ],
        )),
        right: Box::new(Expr::Literal(Value::from(0_u64))),
    };
    Expr::and_all([Some(org_prefix), Some(cap_check)]).unwrap_or(Expr::Literal(Value::Bool(false)))
}

pub(crate) fn is_valid_internal_predicate(
    expr: &Expr,
    alias: &str,
    column: &str,
    table: &str,
    access_level: u32,
    query_type: Option<QueryType>,
    ctx: &SecurityContext,
) -> bool {
    if !is_active(ctx) || access_level > DEFAULT_PATH_ACCESS_LEVEL {
        return false;
    }
    let Some(expected_cap) = capability_bit_for_table(table, query_type) else {
        return false;
    };
    let expected_org_prefix = format!("{}/", ctx.org_id);
    let expected_dict = dict_name_for_table(table);

    let Expr::BinaryOp {
        op: Op::And,
        left,
        right,
    } = expr
    else {
        return false;
    };

    let has_org_prefix = matches!(
        left.as_ref(),
        Expr::FuncCall {
            name: Function::StartsWith,
            args,
        } if matches!(
            args.as_slice(),
            [
                Expr::Column {
                    table: t,
                    column: n,
                },
                Expr::Param {
                    value: Value::String(prefix),
                    ..
                },
            ] if t == alias && n == column && prefix == &expected_org_prefix
        )
    );
    if !has_org_prefix {
        return false;
    }

    matches!(
        right.as_ref(),
        Expr::BinaryOp {
            op: Op::Ne,
            left: bit_and,
            right: zero,
        } if matches!(zero.as_ref(), Expr::Literal(v) if v.as_u64() == Some(0))
            && matches!(
                bit_and.as_ref(),
                Expr::FuncCall {
                    name: Function::BitAnd,
                    args,
                } if matches!(
                    args.as_slice(),
                    [
                        Expr::FuncCall {
                            name: Function::DictGetOrDefault,
                            args: dict_args,
                        },
                        Expr::FuncCall {
                            name: Function::ToInt64,
                            args: mask_args,
                        },
                    ] if matches!(
                        dict_args.as_slice(),
                        [
                            Expr::Literal(Value::String(dict)),
                            Expr::Literal(Value::String(attr)),
                            Expr::Column {
                                table: t,
                                column: n,
                            },
                            Expr::FuncCall {
                                name: Function::ToInt64,
                                args: default_args,
                            },
                        ] if dict == &expected_dict
                            && attr == CAPABILITY_MASK_ATTR
                            && t == alias
                            && n == column
                            && matches!(
                                default_args.as_slice(),
                                [Expr::Literal(v)] if v.as_u64() == Some(0)
                            )
                    ) && matches!(
                        mask_args.as_slice(),
                        [Expr::Literal(v)] if v.as_u64() == Some(u64::from(expected_cap))
                    )
                )
            )
    )
}

fn version_prefix(table: &str) -> &str {
    if let Some(rest) = table.strip_prefix('v')
        && let Some(underscore_idx) = rest.find('_')
        && underscore_idx > 0
        && rest[..underscore_idx].bytes().all(|b| b.is_ascii_digit())
    {
        return &table[..=underscore_idx + 1];
    }
    ""
}

fn strip_version_prefix(table: &str) -> &str {
    &table[version_prefix(table).len()..]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AuthorizedPath, Frontend, compile};
    use std::path::Path;
    use std::sync::{Arc, LazyLock};

    static ONTOLOGY: LazyLock<Arc<ontology::Ontology>> = LazyLock::new(|| {
        Arc::new(ontology::Ontology::load_embedded().expect("ontology must load"))
    });

    fn sm_zero_membership_ctx() -> SecurityContext {
        SecurityContext::new_with_roles(1, vec![])
            .unwrap()
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(true)
    }

    fn sm_hybrid_ctx() -> SecurityContext {
        SecurityContext::new_with_roles(1, vec![AuthorizedPath::new("1/100/", 20)])
            .unwrap()
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(true)
    }

    #[test]
    // unit-test: YAML compiler fixtures use a fixed security context without realm or internal_access permutations
    fn activation_requires_non_admin_sm_or_dedicated_with_internal_access() {
        assert!(is_active(&sm_zero_membership_ctx()));

        let dedicated = SecurityContext::new_with_roles(1, vec![])
            .unwrap()
            .with_realm(Some(Realm::Dedicated))
            .with_internal_access(true);
        assert!(is_active(&dedicated));

        let saas = SecurityContext::new_with_roles(1, vec![AuthorizedPath::new("1/100/", 20)])
            .unwrap()
            .with_realm(Some(Realm::SaaS))
            .with_internal_access(true);
        assert!(!is_active(&saas));

        let admin = SecurityContext::new_with_roles(1, vec![AuthorizedPath::new("1/100/", 20)])
            .unwrap()
            .with_role(true, None)
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(true);
        assert!(!is_active(&admin));

        let no_claim = SecurityContext::new_with_roles(1, vec![AuthorizedPath::new("1/100/", 20)])
            .unwrap()
            .with_realm(Some(Realm::SelfManaged));
        assert!(!is_active(&no_claim));
    }

    #[test]
    // unit-test: verifies per-table capability bit and fail-closed code aggregation rule directly
    fn code_capability_fails_closed_on_aggregation_but_allows_traversal() {
        assert_eq!(
            capability_bit_for_table("v139_gl_definition", Some(QueryType::Traversal)),
            Some(CAP_INTERNAL_CODE)
        );
        assert_eq!(
            capability_bit_for_table("v139_gl_definition", Some(QueryType::Aggregation)),
            None
        );
        assert_eq!(
            capability_bit_for_table("v139_gl_project", Some(QueryType::Aggregation)),
            Some(CAP_INTERNAL_PROJECT)
        );
        assert_eq!(
            capability_bit_for_table("v139_gl_group", Some(QueryType::Aggregation)),
            Some(CAP_INTERNAL_GROUP)
        );
        assert_eq!(
            capability_bit_for_table("v139_gl_issue", Some(QueryType::Traversal)),
            None
        );
    }

    #[test]
    // unit-test: verifies GQL compilation for 0-membership SM internal_access context
    fn zero_membership_project_query_injects_org_scoped_dict_predicate() {
        let compiled = compile(
            "MATCH (p:Project {full_path: 'group/project'}) RETURN p.id LIMIT 5",
            Frontend::Gql,
            &ONTOLOGY,
            &sm_zero_membership_ctx(),
        )
        .unwrap();
        assert!(compiled.base.sql.contains("startsWith("));
        assert!(
            compiled
                .base
                .sql
                .contains("dictGetOrDefault('gl_path_visibility_dict'")
        );
        assert!(compiled.base.sql.contains("toInt64("));
        assert!(
            compiled
                .base
                .params
                .values()
                .any(|v| v.value.as_u64() == Some(2))
        );
    }

    #[test]
    // unit-test: verifies GQL compilation for hybrid SM internal_access context
    fn hybrid_project_query_ors_member_and_internal_predicates() {
        let compiled = compile(
            "MATCH (p:Project {full_path: 'group/project'}) RETURN p.id LIMIT 5",
            Frontend::Gql,
            &ONTOLOGY,
            &sm_hybrid_ctx(),
        )
        .unwrap();
        assert!(compiled.base.sql.contains("OR"));
        assert!(
            compiled
                .base
                .sql
                .contains("dictGetOrDefault('gl_path_visibility_dict'")
        );
    }

    #[test]
    // unit-test: verifies unredacted code aggregation fails closed for internal_access contexts
    fn code_aggregation_fails_closed_for_zero_membership_and_stays_member_only_for_hybrid() {
        let gql = "MATCH (d:Definition {name: 'foo'}) RETURN count(d) AS total";

        let zero = compile(gql, Frontend::Gql, &ONTOLOGY, &sm_zero_membership_ctx()).unwrap();
        assert!(!zero.base.sql.contains("dictGetOrDefault"));
        assert!(
            zero.base
                .params
                .values()
                .any(|v| v.value == Value::Bool(false))
        );

        let hybrid = compile(gql, Frontend::Gql, &ONTOLOGY, &sm_hybrid_ctx()).unwrap();
        assert!(!hybrid.base.sql.contains("dictGetOrDefault"));
        assert!(hybrid.base.sql.contains("startsWith("));
    }

    #[test]
    // unit-test: verifies gl_code_edge widens for Traversal and stays member-only for Aggregation
    fn code_edge_widens_for_traversal_and_stays_member_only_for_aggregation() {
        assert_eq!(
            capability_bit_for_table("v139_gl_code_edge", Some(QueryType::Traversal)),
            Some(CAP_INTERNAL_CODE)
        );
        assert_eq!(
            capability_bit_for_table("v139_gl_code_edge", Some(QueryType::Aggregation)),
            None
        );

        let traversal = compile(
            "MATCH (a:Definition {definition_type: 'Method'})-[:CALLS]->(b:Definition) RETURN a.id LIMIT 10",
            Frontend::Gql,
            &ONTOLOGY,
            &sm_zero_membership_ctx(),
        )
        .unwrap();
        assert!(traversal.base.sql.contains("gl_path_visibility_dict"));
        assert!(
            !traversal.base.sql.contains("WHERE ({") && traversal.base.sql.contains("gl_code_edge"),
            "unexpected CALLS SQL: {}\nparams: {:?}",
            traversal.base.sql,
            traversal.base.params
        );

        let aggregation = compile(
            "MATCH (a:Definition {definition_type: 'Method'})-[:CALLS]->(b:Definition) RETURN count(b) AS n",
            Frontend::Gql,
            &ONTOLOGY,
            &sm_zero_membership_ctx(),
        )
        .unwrap();
        assert!(!aggregation.base.sql.contains("dictGetOrDefault"));
    }

    #[test]
    // unit-test: verifies security_check AST predicate verifier rejects mismatched org, bit, or aggregation code predicate
    fn security_check_rejects_mismatched_org_bit_or_aggregation_code_predicate() {
        let ctx = sm_zero_membership_ctx();
        let pred = build_internal_predicate(&ctx, "d", "v139_gl_definition", CAP_INTERNAL_CODE);
        assert!(is_valid_internal_predicate(
            &pred,
            "d",
            "traversal_path",
            "v139_gl_definition",
            DEFAULT_PATH_ACCESS_LEVEL,
            Some(QueryType::Traversal),
            &ctx,
        ));
        assert!(!is_valid_internal_predicate(
            &pred,
            "d",
            "traversal_path",
            "v139_gl_definition",
            DEFAULT_PATH_ACCESS_LEVEL,
            Some(QueryType::Aggregation),
            &ctx,
        ));
        let other_org = SecurityContext::new_with_roles(2, vec![])
            .unwrap()
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(true);
        assert!(!is_valid_internal_predicate(
            &pred,
            "d",
            "traversal_path",
            "v139_gl_definition",
            DEFAULT_PATH_ACCESS_LEVEL,
            Some(QueryType::Traversal),
            &other_org,
        ));
    }

    #[test]
    // unit-test: architectural containment guardrail ensuring gl_path_visibility_dict references stay in owning modules
    fn visibility_dictionary_logic_is_contained_to_owning_modules() {
        let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let crates_dir = workspace_root.join("crates");
        let allowed = [
            "crates/query-engine/compiler/src/passes/internal_visibility.rs",
            "crates/orbit-migrations/src/internal_visibility.rs",
            "crates/orbit-server/src/active_schema.rs",
        ];
        let mut violations = Vec::new();
        scan_rs_files(&crates_dir, workspace_root, &allowed, &mut violations);
        assert!(
            violations.is_empty(),
            "gl_path_visibility_dict references must stay contained in owning modules; found: {violations:?}"
        );
    }

    fn scan_rs_files(
        dir: &Path,
        workspace_root: &Path,
        allowed: &[&str],
        violations: &mut Vec<String>,
    ) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().is_some_and(|n| n == "integration-tests") {
                    continue;
                }
                scan_rs_files(&path, workspace_root, allowed, violations);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let rel = path
                    .strip_prefix(workspace_root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                if allowed.contains(&rel.as_str()) {
                    continue;
                }
                if let Ok(contents) = std::fs::read_to_string(&path)
                    && (contents.contains("gl_path_visibility_dict")
                        || contents.contains("capability_mask"))
                {
                    violations.push(rel);
                }
            }
        }
    }
}
