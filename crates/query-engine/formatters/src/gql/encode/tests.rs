use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, ListArray, StringArray, StructArray};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use compiler::input::{RelationshipColumn, RelationshipColumnKind};
use compiler::{
    CompiledQueryContext, EdgeMeta, HydrationPlan, ParameterizedQuery, ResultContext,
    edge_kinds_column, neighbor_id_column, neighbor_is_outgoing_column, neighbor_type_column,
    path_column, relationship_type_column,
};
use orbit_arrow::ColumnValue;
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

fn hydrate(output: &mut PipelineOutput, key: &str, value: &str) {
    for row in output.query_result.authorized_rows_mut() {
        for node in row.dynamic_nodes_mut() {
            if node.entity_type == "User" {
                node.properties
                    .insert(key.into(), ColumnValue::String(value.into()));
            }
        }
    }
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
// unit-test: pending YAML migration
fn traversal_keeps_every_result_row_and_reports_the_next_page() {
    let page = PaginationMeta {
        has_more: true,
        truncated: true,
    };
    let output = output(
        json!({"query_type": "traversal", "nodes": [{"id": "u", "entity": "User"}, {"id": "g", "entity": "Group"}]}),
        &[("u", "User"), ("g", "Group")],
        vec![
            column("_orbit_u_id", ints(&[1, 1])),
            column("_orbit_u_type", strings(&["User", "User"])),
            column("u_username", strings(&["root", "root"])),
            column("_orbit_g_id", ints(&[22, 22])),
            column("_orbit_g_type", strings(&["Group", "Group"])),
        ],
        Some(page),
    );
    assert_eq!(
        encode(&output),
        "+-------------------------------------------------------+\n\
         | u                                 | g                 |\n\
         +-------------------------------------------------------+\n\
         | (:User {id: 1, username: \"root\"}) | (:Group {id: 22}) |\n\
         | (:User {id: 1, username: \"root\"}) | (:Group {id: 22}) |\n\
         +-------------------------------------------------------+\n\
         \n\
         2 rows, more available\n"
    );
}

#[test]
// unit-test: pending YAML migration
fn returned_relationships_add_columns_in_return_order() {
    let mut output = output(
        json!({"query_type": "traversal",
               "nodes": [{"id": "u", "entity": "User"}, {"id": "mr", "entity": "MergeRequest"}],
               "relationships": [{"type": ["AUTHORED", "APPROVED"], "from": "u", "to": "mr"}]}),
        &[("u", "User"), ("mr", "MergeRequest")],
        vec![
            column("_orbit_u_id", ints(&[1, 1])),
            column("_orbit_u_type", strings(&["User", "User"])),
            column("_orbit_mr_id", ints(&[7, 8])),
            column("_orbit_mr_type", strings(&["MergeRequest", "MergeRequest"])),
            column("_orbit_e0_kind", strings(&["APPROVED", "AUTHORED"])),
        ],
        None,
    );
    output.result_context.add_edge(EdgeMeta {
        column_prefix: "_orbit_e0_".into(),
        path_column: None,
        rel_types: vec!["AUTHORED".into(), "APPROVED".into()],
        from_alias: String::new(),
        to_alias: String::new(),
        type_column: "_orbit_e0_kind".into(),
        src_column: "_orbit_e0_src".into(),
        src_type_column: "_orbit_e0_src_kind".into(),
        dst_column: "_orbit_e0_dst".into(),
        dst_type_column: "_orbit_e0_dst_kind".into(),
        relationship: 0,
    });
    let relationship_return = &mut Arc::get_mut(&mut output.compiled)
        .unwrap()
        .input
        .relationship_return;
    relationship_return.column_order = vec!["kind".into(), "mr".into(), "r".into()];
    relationship_return.columns = vec![
        RelationshipColumn {
            name: "kind".into(),
            relationship: 0,
            kind: RelationshipColumnKind::Type,
        },
        RelationshipColumn {
            name: "r".into(),
            relationship: 0,
            kind: RelationshipColumnKind::Relationship,
        },
    ];
    assert_eq!(
        encode(&output),
        "+----------------------------------------------------------------------+\n\
         | kind       | mr                      | r           | u               |\n\
         +----------------------------------------------------------------------+\n\
         | \"APPROVED\" | (:MergeRequest {id: 7}) | [:APPROVED] | (:User {id: 1}) |\n\
         | \"AUTHORED\" | (:MergeRequest {id: 8}) | [:AUTHORED] | (:User {id: 1}) |\n\
         +----------------------------------------------------------------------+\n\
         \n\
         2 rows\n"
    );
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
// unit-test: pending YAML migration
fn neighbors_follow_the_stored_edge_direction() {
    let mut output = output(
        json!({"query_type": "neighbors", "nodes": [{"id": "c", "entity": "Group", "node_ids": [22]}],
               "neighbors": {"direction": "both"}}),
        &[("c", "Group")],
        vec![
            column("_orbit_c_id", ints(&[22, 22])),
            column("_orbit_c_type", strings(&["Group", "Group"])),
            column(neighbor_id_column(), ints(&[1, 2])),
            column(neighbor_type_column(), strings(&["User", "Project"])),
            column(
                relationship_type_column(),
                strings(&["MEMBER_OF", "CONTAINS"]),
            ),
            column(neighbor_is_outgoing_column(), ints(&[0, 1])),
        ],
        None,
    );
    hydrate(&mut output, "username", "root");
    let table = encode(&output);
    assert!(
        table.contains("(:Group {id: 22})<-[:MEMBER_OF]-(:User {id: 1, username: \"root\"})"),
        "{table}"
    );
    assert!(
        table.contains("(:Group {id: 22})-[:CONTAINS]->(:Project {id: 2})"),
        "{table}"
    );
    assert!(table.ends_with("\n2 rows\n"), "{table}");
}

#[test]
// unit-test: pending YAML migration
fn path_finding_prints_each_distinct_path_once() {
    let ids = Int64Array::from(vec![1, 2, 3, 1, 2, 3, 1, 4, 3]);
    let labels = StringArray::from(vec![
        "User", "Group", "Project", "User", "Group", "Project", "User", "Group", "Project",
    ]);
    let nodes = StructArray::new(
        vec![
            Arc::new(Field::new("1", DataType::Int64, false)),
            Arc::new(Field::new("2", DataType::Utf8, false)),
        ]
        .into(),
        vec![Arc::new(ids) as _, Arc::new(labels) as _],
        None,
    );
    let node_field = Arc::new(Field::new("item", nodes.data_type().clone(), true));
    let paths = ListArray::new(
        node_field,
        OffsetBuffer::new(vec![0i32, 3, 6, 9].into()),
        Arc::new(nodes),
        None,
    );
    let kinds = StringArray::from(vec![
        "MEMBER_OF",
        "CONTAINS",
        "MEMBER_OF",
        "CONTAINS",
        "MEMBER_OF",
        "CONTAINS",
    ]);
    let kinds = ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::new(vec![0i32, 2, 4, 6].into()),
        Arc::new(kinds),
        None,
    );
    let mut output = output(
        json!({"query_type": "path_finding",
               "nodes": [{"id": "u", "entity": "User"}, {"id": "p", "entity": "Project"}],
               "path": {"type": "shortest", "from": "u", "to": "p", "max_depth": 2}}),
        &[],
        vec![
            (path_column().to_string(), Arc::new(paths) as ArrayRef),
            (edge_kinds_column().to_string(), Arc::new(kinds) as ArrayRef),
        ],
        None,
    );
    hydrate(&mut output, "username", "root");
    let table = encode(&output);
    assert!(table.contains("| (:User {id: 1, username: \"root\"})-[:MEMBER_OF]->(:Group {id: 2})-[:CONTAINS]->(:Project {id: 3}) |"), "{table}");
    assert!(table.contains("(:Group {id: 4})"), "{table}");
    assert!(table.ends_with("\n2 rows\n"), "{table}");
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
