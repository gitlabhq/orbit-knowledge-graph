use std::collections::HashMap;

use arrow::record_batch::RecordBatch;
use orbit_arrow::{ArrowUtils, ColumnValue};

use super::DispatchedMessage;
use super::format::{DispatchExpect, EdgeExpect, Expect, Matcher, NodeExpect, RowMatcher};
use super::seed::prefix_graph_table;
use crate::assertions::{
    EdgeCheckSource, assert_edge_tags_by_source, assert_edge_tags_by_target, edge_check_sources,
};
use crate::context::TestContext;
use crate::t;

pub async fn check_expect(
    ctx: &TestContext,
    expect: &Expect,
    dispatched: &[DispatchedMessage],
    location: &str,
) {
    ctx.execute("SYSTEM FLUSH ASYNC INSERT QUEUE").await;
    for (table, node_expect) in &expect.nodes {
        check_nodes(ctx, table, node_expect, location).await;
    }
    for edge_expect in &expect.edges {
        check_edges(ctx, edge_expect, location).await;
    }
    for (table, expected_total) in &expect.totals {
        check_total(ctx, table, *expected_total, location).await;
    }
    for dispatch_expect in &expect.dispatched {
        check_dispatched(dispatched, dispatch_expect, location);
    }
}

async fn check_nodes(ctx: &TestContext, table: &str, expect: &NodeExpect, location: &str) {
    let batches = ctx
        .query(&format!("SELECT * FROM {} FINAL", t(table)))
        .await;
    let rows = extract_rows(&batches);

    if let Some(expected) = expect.expected_count() {
        assert_eq!(
            rows.len(),
            expected,
            "{location}: expected {expected} rows in {table}, got {}",
            rows.len()
        );
    }

    for matcher in &expect.rows {
        assert_exactly_one_match(&rows, matcher, &format!("{location}: {table}"));
    }
}

async fn check_edges(ctx: &TestContext, expect: &EdgeExpect, location: &str) {
    let kind = &expect.kind;
    let sources = edge_check_sources(kind, expect.from.as_deref(), expect.to.as_deref());
    let edge_location = format!("{location}: {kind} edges");
    let mut rows = Vec::new();
    for source in sources {
        match source {
            EdgeCheckSource::EdgeTable { sql, copies } => {
                let table_rows = extract_rows(&ctx.query(&sql).await);
                for copy in copies {
                    let copy_rows = extract_rows(&ctx.query(&copy).await);
                    assert_eq!(
                        copy_rows, table_rows,
                        "{edge_location}: copy disagrees with its source table: {copy}"
                    );
                }
                rows.extend(table_rows);
            }
            EdgeCheckSource::ForeignKey {
                sql,
                leak_check_sql,
            } => {
                let batches = ctx.query(&sql).await;
                rows.extend(extract_rows(&batches));
                let leak_batches = ctx.query(&leak_check_sql).await;
                let leaked = extract_rows(&leak_batches)
                    .first()
                    .and_then(|row| row["c"].coerce::<i64>())
                    .unwrap_or(0);
                assert_eq!(
                    leaked, 0,
                    "{edge_location}: FK-backed variant leaked {leaked} duplicate rows into edge table"
                );
            }
        }
    }

    if let Some(expected) = expect.count {
        assert_eq!(
            rows.len(),
            expected,
            "{edge_location}: expected {expected}, got {}",
            rows.len()
        );
    }

    if let Some(expected_path) = &expect.traversal_path {
        for (i, row) in rows.iter().enumerate() {
            let actual = &row["traversal_path"];
            assert_eq!(
                actual,
                &ColumnValue::String(expected_path.as_str().to_string()),
                "{edge_location}: row {i} should have traversal_path '{expected_path}', got {actual:?}"
            );
        }
    }

    for matcher in &expect.rows {
        assert_exactly_one_match(&rows, matcher, &edge_location);
    }

    if !expect.source_tags.is_empty() {
        let (from, to) = expect_endpoint_kinds(expect, &edge_location);
        let expected = tag_pairs(&expect.source_tags);
        let expected_refs = tag_pair_refs(&expected);
        assert_edge_tags_by_source(ctx, kind, from, to, "source_tags", &expected_refs).await;
    }
    if !expect.target_tags.is_empty() {
        let (from, to) = expect_endpoint_kinds(expect, &edge_location);
        let expected = tag_pairs(&expect.target_tags);
        let expected_refs = tag_pair_refs(&expected);
        assert_edge_tags_by_target(ctx, kind, from, to, "target_tags", &expected_refs).await;
    }
}

fn expect_endpoint_kinds<'a>(expect: &'a EdgeExpect, edge_location: &str) -> (&'a str, &'a str) {
    match (&expect.from, &expect.to) {
        (Some(from), Some(to)) => (from.as_str(), to.as_str()),
        _ => panic!("{edge_location}: edge expectations require both from: and to:"),
    }
}

fn tag_pairs(tags: &std::collections::BTreeMap<i64, Vec<String>>) -> Vec<(i64, Vec<&str>)> {
    tags.iter()
        .map(|(id, t)| (*id, t.iter().map(String::as_str).collect()))
        .collect()
}

fn tag_pair_refs<'a>(pairs: &'a [(i64, Vec<&'a str>)]) -> Vec<(i64, &'a [&'a str])> {
    pairs.iter().map(|(id, t)| (*id, t.as_slice())).collect()
}

async fn check_total(ctx: &TestContext, table: &str, expected: usize, location: &str) {
    let physical = prefix_graph_table(table);
    let batches = ctx
        .query(&format!("SELECT count() AS c FROM {physical} FINAL"))
        .await;
    let actual = extract_rows(&batches)
        .first()
        .and_then(|row| row["c"].coerce::<i64>())
        .unwrap_or(0);
    assert_eq!(
        actual, expected as i64,
        "{location}: expected {expected} total rows in {table}, got {actual}"
    );
}

fn extract_rows(batches: &[RecordBatch]) -> Vec<HashMap<String, ColumnValue>> {
    batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows()).map(|i| ArrowUtils::extract_row(batch, i)))
        .collect()
}

fn assert_exactly_one_match(
    rows: &[HashMap<String, ColumnValue>],
    matcher: &RowMatcher,
    location: &str,
) {
    if !rows.is_empty() {
        for column in matcher.keys() {
            assert!(
                rows.iter().any(|row| row.contains_key(column)),
                "{location}: matcher references column '{column}' that is absent from every row; \
                 check the column name against the table schema"
            );
        }
    }
    let matching = rows.iter().filter(|row| row_matches(row, matcher)).count();
    if matching == 1 {
        return;
    }
    let described: Vec<String> = rows.iter().map(|row| describe_row(row, matcher)).collect();
    panic!(
        "{location}: matcher {matcher:?} matched {matching} rows (expected exactly 1); \
         actual rows (matched columns only):\n  {}",
        described.join("\n  ")
    );
}

fn row_matches(row: &HashMap<String, ColumnValue>, matcher: &RowMatcher) -> bool {
    matcher.iter().all(|(column, expected)| {
        row.get(column)
            .is_some_and(|actual| value_matches(expected, actual))
    })
}

fn value_matches(expected: &Matcher, actual: &ColumnValue) -> bool {
    match expected {
        Matcher::Contains(c) => actual.as_string().is_some_and(|s| s.contains(&c.contains)),
        Matcher::Not(n) => ColumnValue::from(n.not.clone()) != *actual,
        Matcher::Value(value) => {
            let json = serde_json::to_value(value).expect("YAML value converts to JSON");
            ColumnValue::from(json) == *actual
        }
    }
}

fn check_dispatched(dispatched: &[DispatchedMessage], expect: &DispatchExpect, location: &str) {
    let payloads: Vec<&serde_json::Value> = dispatched
        .iter()
        .filter(|message| message.kind == expect.kind)
        .map(|message| &message.payload)
        .collect();
    let kind_location = format!("{location}: {} requests", expect.kind);

    if let Some(expected) = expect.count {
        assert_eq!(
            payloads.len(),
            expected,
            "{kind_location}: expected {expected}, got {}",
            payloads.len()
        );
    }

    for matcher in &expect.rows {
        assert_exactly_one_request_match(&payloads, matcher, &kind_location);
    }
}

fn assert_exactly_one_request_match(
    payloads: &[&serde_json::Value],
    matcher: &RowMatcher,
    location: &str,
) {
    let matching = payloads
        .iter()
        .filter(|payload| request_matches(payload, matcher))
        .count();
    if matching == 1 {
        return;
    }
    panic!(
        "{location}: matcher {matcher:?} matched {matching} requests (expected exactly 1); \
         actual payloads:\n  {}",
        payloads
            .iter()
            .map(|p| p.to_string())
            .collect::<Vec<_>>()
            .join("\n  ")
    );
}

fn request_matches(payload: &serde_json::Value, matcher: &RowMatcher) -> bool {
    matcher.iter().all(|(field, expected)| {
        payload
            .get(field)
            .is_some_and(|actual| request_value_matches(expected, actual))
    })
}

fn request_value_matches(expected: &Matcher, actual: &serde_json::Value) -> bool {
    match expected {
        Matcher::Contains(c) => match actual {
            serde_json::Value::Array(items) => items
                .iter()
                .any(|item| item.as_str() == Some(c.contains.as_str())),
            serde_json::Value::String(s) => s.contains(&c.contains),
            _ => false,
        },
        Matcher::Not(n) => n.not != *actual,
        Matcher::Value(value) => {
            let json = serde_json::to_value(value).expect("YAML value converts to JSON");
            json == *actual
        }
    }
}

fn describe_row(row: &HashMap<String, ColumnValue>, matcher: &RowMatcher) -> String {
    let fields: Vec<String> = matcher
        .keys()
        .map(|column| format!("{column}={:?}", row.get(column)))
        .collect();
    format!("{{ {} }}", fields.join(", "))
}
