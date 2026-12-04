use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use compiler::{CompiledQueryContext, HydrationPlan, ParameterizedQuery, ResultContext};
use serde_json::{Map, Value, json};
use shared::{PaginationMeta, PipelineOutput};
use types::QueryResult;

use super::{encode, literal, node_literal, render};

fn output(
    input: Value,
    context: &[(&str, &str)],
    columns: Vec<(String, ArrayRef)>,
    pagination: Option<PaginationMeta>,
) -> PipelineOutput {
    let input: compiler::Input = serde_json::from_value(input).unwrap();
    let mut result_context = ResultContext::new().with_query_type(input.query_type);
    for (alias, entity) in context {
        result_context.add_node(alias, entity);
    }
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, array)| Field::new(name, array.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    let query_result = QueryResult::from_batches(&[batch], &result_context).unwrap();
    PipelineOutput {
        row_count: query_result.authorized_count(),
        redacted_count: 0,
        query_type: input.query_type.to_string(),
        raw_query_strings: vec![],
        compiled: Arc::new(CompiledQueryContext {
            query_type: input.query_type,
            ast: compiler::ast::Node::Query(Box::default()),
            base: ParameterizedQuery {
                sql: String::new(),
                params: HashMap::new(),
                result_context: result_context.clone(),
                query_config: Default::default(),
                dialect: Default::default(),
            },
            hydration: HydrationPlan::None,
            input,
            has_virtual_columns: false,
        }),
        query_result,
        result_context,
        execution_log: vec![],
        pagination,
    }
}

fn ints(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn column(name: &str, array: ArrayRef) -> (String, ArrayRef) {
    (name.to_string(), array)
}

fn cells(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| value.to_string()).collect()
}

#[test]
// unit-test: exact GQL table encoder output (padding, header, row count)
fn renders_a_padded_table_with_a_row_count() {
    let table = render(
        &cells(&["u", "g"]),
        &[
            cells(&["(:User {id: 1})", "(:Group {id: 22})"]),
            cells(&["NULL", "(:Group {id: 3})"]),
        ],
        None,
    );
    assert_eq!(
        table,
        "+-------------------------------------+\n\
         | u               | g                 |\n\
         +-------------------------------------+\n\
         | (:User {id: 1}) | (:Group {id: 22}) |\n\
         | NULL            | (:Group {id: 3})  |\n\
         +-------------------------------------+\n\
         \n\
         2 rows\n"
    );
}

#[test]
// unit-test: exact GQL table encoder output (padding, header, row count)
fn empty_results_keep_the_header_and_report_more_pages() {
    let page = PaginationMeta {
        has_more: true,
        truncated: true,
    };
    assert_eq!(
        render(&cells(&["n"]), &[], Some(&page)),
        "+---+\n| n |\n+---+\n+---+\n\n0 rows, more available\n"
    );
    assert!(render(&cells(&["n"]), &[cells(&["1"])], None).ends_with("\n1 row\n"));
}

#[test]
// unit-test: cypher-shell literal encoding is exact encoder output
fn values_use_cypher_shell_literals() {
    let mut properties = Map::new();
    for (key, value) in [
        ("username", json!("zoë \"z\"")),
        ("confidential", json!(false)),
        ("score", json!(2.0)),
        ("milestone", json!(null)),
        ("labels", json!(["bug", "p1"])),
    ] {
        properties.insert(key.into(), value);
    }
    assert_eq!(
        node_literal("User", 7, &properties),
        "(:User {id: 7, username: \"zoë \\\"z\\\"\", confidential: FALSE, labels: [\"bug\", \"p1\"], score: 2.0})"
    );
    assert_eq!(literal(&json!(null), "x"), "NULL");
    assert_eq!(literal(&json!(true), "x"), "TRUE");
    assert!(literal(&json!("x".repeat(250)), "description").ends_with("...\""));
}

#[test]
// unit-test: exact GQL table encoder output (padding, header, row count)
fn node_groups_render_as_nodes() {
    let output = output(
        json!({"query_type": "aggregation",
               "nodes": [{"id": "g", "entity": "Group"}, {"id": "u", "entity": "User"}],
               "relationships": [{"type": "MEMBER_OF", "from": "u", "to": "g"}],
               "group_by": ["g"], "aggregations": [{"count": "u", "as": "user_count"}]}),
        &[("g", "Group")],
        vec![
            column("_orbit_g_id", ints(&[22])),
            column("_orbit_g_type", strings(&["Group"])),
            column("g_name", strings(&["Toolbox"])),
            column("user_count", ints(&[3])),
        ],
        None,
    );
    let table = encode(&output);
    assert!(
        table.contains("| g                                  | user_count |"),
        "{table}"
    );
    assert!(
        table.contains("| (:Group {id: 22, name: \"Toolbox\"}) | 3          |"),
        "{table}"
    );
}

#[test]
// unit-test: exact GQL table encoder output (padding, header, row count)
fn truncated_text_reports_its_length_and_long_cells_skip_padding() {
    let mut properties = Map::new();
    properties.insert("description".into(), json!("x".repeat(250)));
    assert!(node_literal("Issue", 1, &properties).ends_with("description_len: 250})"));

    let long = "y".repeat(200);
    let table = render(&cells(&["n"]), &[cells(&[&long]), cells(&["short"])], None);
    let short = table.lines().find(|line| line.contains("short")).unwrap();
    assert_eq!(short.chars().count(), 124, "{table}");
    assert!(
        table.starts_with(&format!("+{}+\n", "-".repeat(122))),
        "{table}"
    );
}
