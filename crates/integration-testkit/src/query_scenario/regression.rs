use query_engine::compiler::input::parse_input;
use serde_json::{Value, json};

use super::run_duckdb_dir;

fn run_suite(query: Value, expect: &str) {
    run_suite_with(json!({"backends": ["duckdb"]}), query, expect);
}

fn run_suite_with(config: Value, query: Value, expect: &str) {
    let suite = tempfile::tempdir().unwrap();
    let presets = tempfile::tempdir().unwrap();
    let definitions: Vec<_> = ["alpha", "beta", "gamma", "delta"].iter().enumerate().map(|(index, name)| json!({
        "id": index + 1, "project_id": 1000, "traversal_path": "1/100/1000/", "branch": "main",
        "commit_sha": "abc123", "file_path": "src/test.rs", "fqn": name, "name": name,
        "definition_type": "Function", "start_line": 1, "end_line": 2, "start_byte": 0,
        "end_byte": 10, "start_char": 0, "end_char": 5,
    })).collect();
    let edges: Vec<_> = [(1, 2), (2, 3), (2, 4)]
        .iter()
        .map(|(from, to)| {
            json!({
                "traversal_path": "1/100/1000/", "source_id": from, "source_kind": "Definition",
                "relationship_kind": "CALLS", "target_id": to, "target_kind": "Definition",
            })
        })
        .collect();
    std::fs::write(
        presets.path().join("seed.yaml"),
        json!({
            "local": {"gl_definition": definitions, "gl_edge": edges},
            "solo": {"gl_definition": [{
                "id": 9, "project_id": 1000, "traversal_path": "1/100/1000/", "branch": "main",
                "commit_sha": "abc123", "file_path": "src/solo.rs", "fqn": "solo", "name": "solo",
                "definition_type": "Function", "start_line": 1, "end_line": 2, "start_byte": 0,
                "end_byte": 10, "start_char": 0, "end_char": 5,
            }]},
        })
        .to_string(),
    )
    .unwrap();
    let expect: Value = orbit_utils::yaml::from_str(expect).unwrap();
    std::fs::write(
        suite.path().join("contract.yaml"),
        json!({
            "config": config, "query": query, "expect": expect,
        })
        .to_string(),
    )
    .unwrap();
    run_duckdb_dir(
        suite.path().to_str().unwrap(),
        presets.path().to_str().unwrap(),
        "local",
    );
}

fn rejects(query: Value, expect: &str, message: &str) {
    assert_panics(|| run_suite(query, expect), message);
}

#[test]
fn plan_assertions_are_not_query_expectations() {
    let query = json!({"gql": "MATCH (d:Definition {id: 1}) RETURN d.name"});
    for field in [
        "sql_contains: [SELECT]",
        "sql_not_contains: [DROP]",
        "indexes_used: [{table: gl_definition, index: idx_name}]",
        "compile_only: true",
        "hydration: static",
        "settings: {use_query_cache: 1}",
        "skip_requirements: [node_ids]",
    ] {
        rejects(query.clone(), field, "unknown field");
    }
}

fn assert_panics(assertion: impl FnOnce() + std::panic::UnwindSafe, message: &str) {
    let failure = std::panic::catch_unwind(assertion).expect_err("wrong expectation must fail");
    let actual = failure
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| failure.downcast_ref::<&str>().copied())
        .unwrap();
    assert!(
        actual.contains(message),
        "expected '{message}', got '{actual}'"
    );
}

#[test]
fn filtered_returned_nodes_require_a_filter_check() {
    let query = json!({"gql": "MATCH (d:Definition) WHERE d.name STARTS WITH 'alp' RETURN d.name"});
    run_suite(
        query.clone(),
        "nodes: {Definition: {filters: {name: {starts_with: alp}}}}",
    );
    rejects(query, "node_count: 1", "Filter on 'name'");
    run_suite(
        json!({"gql": "MATCH (d:Definition) WHERE d.name = 'none' RETURN d.name"}),
        "node_count: 0",
    );
}

#[test]
fn compound_filters_check_every_operator() {
    let query = json!({"gql": "MATCH (d:Definition {id: 1}) RETURN d.name"});
    run_suite(
        query.clone(),
        "node_count: 1\nnodes: {Definition: {ids: [1], filters: {name: {starts_with: al, ends_with: ha}}}}",
    );
    rejects(
        query,
        "node_count: 1\nnodes: {Definition: {ids: [1], filters: {name: {starts_with: al, ends_with: zz}}}}",
        "failed filter assertion",
    );
}

#[test]
fn typed_edges_check_endpoint_types_and_keep_pair_support() {
    let query = json!({"gql": "MATCH (d:Definition {id: 1})-[:CALLS]->(t:Definition) RETURN d.name, t.name"});
    run_suite(
        query.clone(),
        "node_count: 2\nnodes: {Definition: {ids: [1, 2]}}\nedge_exists: {CALLS: [[1, 2], {from: Definition, from_id: 1, to: Definition, to_id: 2}]}\nedge_absent: {CALLS: [{from: File, from_id: 1, to: Definition, to_id: 2}]}",
    );
    rejects(
        query.clone(),
        "node_count: 2\nedge_exists: {CALLS: [{from: File, from_id: 1, to: Definition, to_id: 2}]}",
        "expected CALLS edge",
    );
    rejects(
        query,
        "node_count: 2\nedge_exists: {CALLS: [[1, 2]]}\nedge_absent: {CALLS: [{from: Definition, from_id: 1, to: Definition, to_id: 2}]}",
        "unexpected CALLS edge",
    );
}

#[test]
fn compile_errors_assert_the_rejection_reason() {
    let query = json!({"gql": "CREATE (d:Definition)"});
    run_suite(query.clone(), "compile_error: schema");
    run_suite(query.clone(), "compile_error: {duckdb: schema, gql: parse}");
    rejects(
        query.clone(),
        "compile_error: parse",
        "rejected as schema, expected parse",
    );
    rejects(
        query.clone(),
        "compile_error: {json: schema}",
        "compile_error names neither backend 'duckdb' nor frontend 'gql'",
    );
    rejects(
        query.clone(),
        "compile_error: syntax",
        "unknown rejection reason 'syntax'",
    );
    rejects(
        query.clone(),
        "compile_error: {cypher: parse}",
        "compile_error key 'cypher'",
    );
    rejects(
        json!({"gql": "MATCH (d:Definition {id: 1}) RETURN d.name"}),
        "compile_error: schema",
        "expected a schema rejection but the query compiled",
    );
    run_suite(
        query.clone(),
        "compile_error: schema\ncompile_error_not_contains: [MERGE, DROP]",
    );
    rejects(
        query.clone(),
        "compile_error: schema\ncompile_error_not_contains: ['Orbit query sy.tax']",
        "compile error shows /Orbit query sy.tax/",
    );
    rejects(
        query.clone(),
        "compile_error_not_contains: [CREATE]",
        "compile_error_not_contains requires compile_error",
    );
    rejects(
        query,
        "compile_error: schema\ncompile_error_not_contains: ['(']",
        "regex parse error",
    );
}

#[test]
fn compile_errors_never_show_private_details() {
    super::response::assert_no_private_details(
        "invalid value at /nodes/0/filters: IN requires 1-100 values; every gl_* alias",
        "safe",
    );
    for (message, shows) in [
        ("scope \"1/100/1000/\" is hidden", "a traversal path"),
        ("no access to 2/", "a traversal path"),
        ("user victim@example.com", "an email address"),
        ("reading v2_gl_user", "a physical table name"),
        ("reading gl_merge_request", "a physical table name"),
        ("value private-query-literal", "a private fixture literal"),
        ("type NOPE_PRIVATE_TYPE", "a private fixture type"),
    ] {
        assert_panics(
            || super::response::assert_no_private_details(message, "leak"),
            &format!("compile error shows {shows}"),
        );
    }
}

#[test]
fn edge_prop_absent_checks_every_edge() {
    let traversal =
        json!({"gql": "MATCH (a:Definition {id: 1})-[:CALLS]->(b:Definition) RETURN a, b"});
    run_suite(
        traversal.clone(),
        "edges: {CALLS: [[1, 2]]}\nedge_prop_absent: [path_id, step, depth]",
    );
    rejects(
        traversal,
        "edges: {CALLS: [[1, 2]]}\nedge_prop_absent: [weight]",
        "edge_prop_absent takes depth, path_id, or step, got weight",
    );
    rejects(
        json!({"json": r#"{"query_type": "path_finding",
            "nodes": [{"id": "a", "entity": "Definition", "node_ids": [1]}, {"id": "b", "entity": "Definition", "node_ids": [3]}],
            "path": {"type": "shortest", "from": "a", "to": "b", "max_depth": 3, "rel_types": ["CALLS"]}}"#}),
        "path_count: 1\nedge_prop_absent: [path_id]",
        "CALLS edge Definition 1 -> Definition 2 has path_id",
    );
}

#[test]
fn aggregation_columns_match_exactly_and_in_order() {
    let query =
        json!({"gql": "MATCH (d:Definition) WHERE d.id >= 1 AND d.id <= 4 RETURN count(d) AS n"});
    let rows = "row_values: [{n: 4}]\n";
    run_suite(
        query.clone(),
        &format!("{rows}aggregation_columns: [{{name: n, function: count, target: d}}]"),
    );
    for columns in [
        "[{name: n, function: sum, target: d}]",
        "[{name: n, function: count, target: d, property: id}]",
        "[{name: n, function: count, target: d}, {name: m, function: count, target: d}]",
    ] {
        rejects(
            query.clone(),
            &format!("{rows}aggregation_columns: {columns}"),
            "aggregation columns mismatch",
        );
    }
}

#[test]
fn toon_expectations_check_text_value_and_absent_keys() {
    let query = json!({"gql": "MATCH (d:Definition {id: 1}) RETURN d.name"});
    let base = "nodes: {Definition: {ids: [1]}}\nformat:\n  toon:\n";
    run_suite(
        query.clone(),
        &format!(
            "{base}    contains: [\"Definition[1]{{id,name}}:\"]\n    ends_with: \"truncated: false\\n\"\n    absent: [edges]\n    value: {{nodes: {{Definition: [{{id: 1, name: alpha}}]}}}}"
        ),
    );
    rejects(
        query.clone(),
        &format!("{base}    value: {{nodes: {{Definition: [{{name: beta}}]}}}}"),
        "toon.nodes.Definition has no distinct item for each of [{\"name\":\"beta\"}]",
    );
    rejects(
        query.clone(),
        &format!("{base}    value: {{nodes: {{Definition: [{{id: 1}}, {{id: 2}}]}}}}"),
        "toon.nodes.Definition has 1 items, expected 2",
    );
    rejects(
        query.clone(),
        &format!("{base}    contains: [absent-fragment]"),
        "toon output lacks \"absent-fragment\"",
    );
    rejects(
        query.clone(),
        &format!("{base}    absent: [nodes]"),
        "toon output has nodes",
    );
    rejects(query, &format!("{base}    exact: true"), "unknown field");
}

#[test]
fn gql_format_expectations_also_run_for_json_queries() {
    let query = json!({"json": r#"{"query_type": "traversal", "nodes": [{"id": "d", "entity": "Definition", "node_ids": [1]}], "limit": 1}"#});
    let base = "nodes: {Definition: {ids: [1]}}\nformat:\n  gql:\n";
    run_suite(query.clone(), &format!("{base}    value: {{header: [d]}}"));
    rejects(
        query,
        &format!("{base}    value: {{header: [e]}}"),
        "gql.header has no distinct item for each of [\"e\"]",
    );
}

#[test]
fn gql_format_expectations_check_text_and_table() {
    let query = json!({"gql": "MATCH (d:Definition {id: 1}) RETURN d.name"});
    let base = "nodes: {Definition: {ids: [1]}}\nformat:\n  gql:\n";
    run_suite(
        query.clone(),
        &format!(
            "{base}    contains: [\"(:Definition {{id: 1, name: \\\"alpha\\\"}})\"]\n    value: {{header: [d], rows: [[\"(:Definition {{id: 1, name: \\\"alpha\\\"}})\"]]}}"
        ),
    );
    rejects(
        query.clone(),
        &format!("{base}    value: {{header: [e]}}"),
        "gql.header has no distinct item for each of [\"e\"]",
    );
    rejects(
        query,
        "nodes: {Definition: {ids: [1]}}\nformat: {csv: {}}",
        "unknown variant `csv`",
    );
}

#[test]
fn seed_presets_replace_the_base_dataset() {
    let query = json!({"gql": "MATCH (d:Definition) WHERE d.id >= 1 AND d.id <= 10 RETURN d.name"});
    run_suite_with(
        json!({"backends": ["duckdb"], "seed": "solo"}),
        query.clone(),
        "nodes: {Definition: {ids: [9]}}",
    );
    run_suite(query, "nodes: {Definition: {ids: [1, 2, 3, 4]}}");
}

#[test]
fn exact_null_and_string_properties_do_not_accept_missing_or_other_types() {
    let query = json!({"gql": "MATCH (d:Definition {id: 1}) RETURN d.name"});
    rejects(
        query.clone(),
        "nodes: {Definition: {ids: [1], rows: [{id: 1, missing: null}]}}",
        "Definition/1.missing expected null",
    );
    rejects(
        query,
        "nodes: {Definition: {ids: [1], rows: [{id: 1, name: 1}]}}",
        "Definition/1.name expected 1",
    );
}

#[test]
fn pages_check_exhaustion_and_global_node_order() {
    let query = json!({"gql": "MATCH (d:Definition) RETURN d.name ORDER BY d.id SKIP 0 LIMIT 2"});
    let pages = "pages:\n  - {node_count: 2, nodes: {Definition: {order: [1, 2]}}}\n  - {node_count: 2, nodes: {Definition: {order: [3, 4]}}}";
    run_suite(
        query.clone(),
        &format!(
            "{pages}\nall_pages: {{node_order: {{Definition: [1, 2, 3, 4]}}, no_duplicate_ids: true, matches_unpaginated: true}}"
        ),
    );
    rejects(
        query.clone(),
        &format!("{pages}\nall_pages: {{node_order: {{Definition: [1, 2, 4, 3]}}}}"),
        "collected Definition order mismatch",
    );
    rejects(
        query,
        "pages: [{node_count: 2, nodes: {Definition: {order: [1, 2]}}}]",
        "page sequence must end at exhaustion",
    );
}

#[test]
fn page_uniqueness_checks_group_nodes_and_typed_edges() {
    let grouped = json!({"gql": "MATCH (d:Definition {id: 2})-[:CALLS]->(t:Definition) RETURN d, t, count(t) AS total SKIP 0 LIMIT 1"});
    let pages = "pages:\n  - {groups: {d: {entity: Definition, ids: [2], count: 1}, t: {entity: Definition, ids: [3]}}}\n  - {groups: {d: {entity: Definition, ids: [2], count: 1}, t: {entity: Definition, ids: [4]}}}";
    run_suite(
        grouped.clone(),
        &format!("{pages}\nall_pages: {{matches_unpaginated: true}}"),
    );
    rejects(
        grouped,
        &format!("{pages}\nall_pages: {{no_duplicate_ids: true}}"),
        "duplicate d:Definition IDs",
    );

    let traversal = json!({"gql": "MATCH (a:Definition {id: 1})-[:CALLS]->(b:Definition)-[:CALLS]->(c:Definition) RETURN a.name, b.name, c.name SKIP 0 LIMIT 1"});
    let pages = "pages:\n  - {node_count: 3, nodes: {Definition: {ids: [1, 2, 3]}}, edges: {CALLS: [[1, 2], [2, 3]]}}\n  - {node_count: 3, nodes: {Definition: {ids: [1, 2, 4]}}, edges: {CALLS: [[1, 2], [2, 4]]}}";
    run_suite(
        traversal.clone(),
        &format!("{pages}\nall_pages: {{matches_unpaginated: true, edge_count: 3}}"),
    );
    rejects(
        traversal,
        &format!("{pages}\nall_pages: {{no_duplicate_edges: true}}"),
        "duplicate typed edges",
    );
}

#[test]
fn repeated_aggregation_runs_check_row_values() {
    let query = json!({"gql": "MATCH (d:Definition) RETURN d.definition_type, count(d) AS total"});
    run_suite(
        query,
        "repeat_count: 3\nrow_count: 1\nrow_values: [{total: 4}]",
    );
}

#[test]
fn repeated_responses_reject_changes_that_individual_expectations_allow() {
    use crate::visitor::tests::sample_grouped_aggregation_response;

    let input = parse_input(r#"{"query_type":"aggregation","nodes":[{"id":"u","entity":"User"}],"group_by":["u"],"aggregations":[{"count":"u","as":"c"}]}"#).unwrap();
    let expect = orbit_utils::yaml::from_str("groups: {u: {entity: User, count: 2}}").unwrap();
    let baseline = serde_json::to_value(sample_grouped_aggregation_response()).unwrap();
    super::assert_response(&input, baseline.clone(), &expect, "baseline");
    super::assert_repeated_response(&baseline, &baseline, 2, "repeat");

    for mutate in [
        (|response: &mut Value| response["rows"].as_array_mut().unwrap().reverse())
            as fn(&mut Value),
        |response: &mut Value| response["rows"][0]["c"] = json!(3),
        |response: &mut Value| response["rows"][0]["u"]["id"] = json!("3"),
        |response: &mut Value| {
            response["rows"][0]["u"]["properties"]["username"] = json!("changed")
        },
    ] {
        let mut response = baseline.clone();
        mutate(&mut response);
        super::assert_response(&input, response.clone(), &expect, "rerun");
        assert_panics(
            || super::assert_repeated_response(&baseline, &response, 2, "repeat"),
            "run 2 returned different ordered results",
        );
    }
}

#[test]
fn repeated_nodes_preserve_order_within_each_entity_type() {
    use crate::visitor::tests::sample_search_response;

    let mut baseline = serde_json::to_value(sample_search_response()).unwrap();
    baseline["nodes"] = json!([
        {"type": "User", "id": "1", "name": "Alice"},
        {"type": "Group", "id": "100", "name": "Public"},
        {"type": "User", "id": "2", "name": "Bob"},
    ]);
    let mut interleaved = baseline.clone();
    interleaved["nodes"].as_array_mut().unwrap().swap(0, 1);
    super::assert_repeated_response(&baseline, &interleaved, 2, "repeat");

    let mut reordered = baseline.clone();
    reordered["nodes"].as_array_mut().unwrap().swap(0, 2);
    assert_panics(
        || super::assert_repeated_response(&baseline, &reordered, 2, "repeat"),
        "different ordered results",
    );
    interleaved["nodes"][1]["name"] = json!("Changed");
    assert_panics(
        || super::assert_repeated_response(&baseline, &interleaved, 2, "repeat"),
        "different ordered results",
    );
}

#[test]
fn top_level_result_fields_are_rejected_next_to_pages() {
    let query = json!({"gql": "MATCH (d:Definition) RETURN d.name SKIP 0 LIMIT 2"});
    for field in [
        "edge_prop_absent: [path_id]",
        "aggregation_columns: [{name: n, function: count, target: d}]",
    ] {
        rejects(
            query.clone(),
            &format!("{field}\npages: [{{}}]"),
            "pages is set alongside top-level result assertions",
        );
    }
}

#[test]
fn page_expectations_reject_fields_that_are_not_executed() {
    let query = json!({"gql": "MATCH (d:Definition) RETURN d.name SKIP 0 LIMIT 2"});
    for field in [
        "repeat_count: 2",
        "compile_error: parse",
        "compile_error_not_contains: [secret]",
        "format: {toon: {absent: [edges]}}",
        "pages: [{}]",
        "all_pages: {page_count: 1}",
    ] {
        rejects(
            query.clone(),
            &format!("pages: [{{{field}}}]"),
            "page 1 supports only result assertions",
        );
    }
}

#[test]
fn empty_aggregation_requires_rows_and_column_metadata() {
    use crate::visitor::tests::sample_grouped_aggregation_response;

    let input = parse_input(r#"{"query_type":"aggregation","nodes":[{"id":"u","entity":"User"}],"group_by":["u"],"aggregations":[{"count":"u","as":"c"}]}"#).unwrap();
    let expect = orbit_utils::yaml::from_str("empty_aggregation: true").unwrap();
    let mut baseline = serde_json::to_value(sample_grouped_aggregation_response()).unwrap();
    baseline["rows"] = json!([]);
    super::assert_response(&input, baseline.clone(), &expect, "empty aggregation");
    for field in ["rows", "columns", "group_columns"] {
        let mut response = baseline.clone();
        response.as_object_mut().unwrap().remove(field);
        assert_panics(
            || super::assert_response(&input, response, &expect, "empty aggregation"),
            &format!("aggregation response missing {field}"),
        );
    }
}

#[test]
fn traversal_rejects_aggregation_and_path_assertions() {
    let query = json!({"gql": "MATCH (d:Definition) RETURN d.name"});
    rejects(
        query.clone(),
        "node_count: 4\nrow_count: 0",
        "aggregation assertions require an aggregation query",
    );
    rejects(
        query,
        "node_count: 4\npath_count: 0",
        "path assertions require a path_finding query",
    );
}

#[test]
fn pagination_coverage_compares_typed_node_identities_without_excerpt_values() {
    use crate::visitor::tests::sample_search_response;

    let input =
        parse_input(r#"{"query_type":"traversal","nodes":[{"id":"u","entity":"User"}]}"#).unwrap();
    let mut full = serde_json::to_value(sample_search_response()).unwrap();
    full["pagination"] = json!({"has_more": false, "truncated": false});
    let mut page = full.clone();
    page["nodes"][0]["username"] = json!("page-specific excerpt");
    let mut collected = super::pagination::PageCollection::default();
    collected.push(&super::validate_response(&input, page, "page"));
    collected.assert_matches(
        &super::validate_response(&input, full.clone(), "full"),
        "coverage",
    );

    full["nodes"][0]["type"] = json!("Group");
    assert_panics(
        || collected.assert_matches(&super::validate_response(&input, full, "full"), "coverage"),
        "paginated node set differs from unpaginated result",
    );
}

#[test]
fn numeric_metric_assertions_reject_numeric_strings() {
    use crate::visitor::ResponseView;
    use crate::visitor::tests::{sample_aggregation_response, sample_grouped_aggregation_response};

    for assertion in [
        (|view: &ResponseView| view.assert_row_value_i64(0, "c", 2)) as fn(&ResponseView),
        |view: &ResponseView| view.assert_aggregation_value_i64("c", 2),
    ] {
        let check = |metric: Value| {
            let mut response = sample_aggregation_response();
            response.rows.as_mut().unwrap()[0].insert("c".into(), metric);
            assertion(&ResponseView::new(response));
        };
        check(json!(2));
        assert_panics(|| check(json!("2")), "column 'c' is not an integer");
    }

    let check_group = |metric: Value| {
        let mut response = sample_grouped_aggregation_response();
        response.rows.as_mut().unwrap()[0].insert("c".into(), metric);
        ResponseView::new(response).assert_group_row_value_i64("u", "User", 1, "c", 2);
    };
    check_group(json!(2));
    assert_panics(|| check_group(json!("2")), "column 'c' is not an integer");

    let check_average = |metric: Value| {
        let mut response = sample_grouped_aggregation_response();
        response.rows.as_mut().unwrap()[0].insert("c".into(), metric);
        ResponseView::new(response).assert_group_row_value_f64("u", "User", 1, "c", 2.5);
    };
    check_average(json!(2.5));
    assert_panics(|| check_average(json!("2.5")), "column 'c' is not a number");
}

#[test]
fn path_pages_compare_complete_signatures_against_unpaginated_output() {
    let query = json!({"gql": "MATCH path = ANY SHORTEST (source:Definition {id: 1})-[:CALLS*1..3]->(destination:Definition) WHERE destination.id IN [3, 4] RETURN path SKIP 0 LIMIT 1"});
    run_suite(
        query,
        "pages:\n  - {node_count: 3, path_count: 1, path_destinations: {Definition: [3]}}\n  - {node_count: 3, path_count: 1, path_destinations: {Definition: [4]}}\nall_pages: {matches_unpaginated: true, edge_count: 3}",
    );
}
