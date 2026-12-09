use arrow::array::StringArray;
use ontology::FkOwner;
use orbit_arrow::ArrowUtils;
use orbit_utils::traversal_path::TraversalPath;
use std::collections::BTreeSet;
use std::sync::LazyLock;

use crate::context::TestContext;
use crate::t;

static ONTOLOGY: LazyLock<ontology::Ontology> =
    LazyLock::new(|| ontology::Ontology::load_embedded().expect("embedded ontology should load"));

pub(crate) enum EdgeCheckSource {
    EdgeTable { sql: String, copies: Vec<String> },
    ForeignKey { sql: String, leak_check_sql: String },
}

pub(crate) fn edge_check_sources(
    relationship_kind: &str,
    from: Option<&str>,
    to: Option<&str>,
) -> Vec<EdgeCheckSource> {
    let routes: Vec<&ontology::EdgeEntity> = match (from, to) {
        (Some(f), Some(t_kind)) => ONTOLOGY
            .edge_route(relationship_kind, f, t_kind)
            .into_iter()
            .collect(),
        (None, None) => ONTOLOGY
            .get_edge(relationship_kind)
            .map(|v| v.iter().collect())
            .unwrap_or_default(),
        _ => panic!("{relationship_kind} edges require both from: and to:, or neither"),
    };

    let mut sources = Vec::new();
    let mut edge_table_queries: BTreeSet<(String, String, String)> = BTreeSet::new();

    for route in &routes {
        if let Some(fk_col) = route.fk_column.as_deref() {
            let fk_owner = route.fk_on.unwrap_or_else(|| {
                let source_has = ONTOLOGY
                    .get_node(&route.source_kind)
                    .is_some_and(|n| n.fields.iter().any(|f| f.name == fk_col));
                if source_has {
                    FkOwner::Source
                } else {
                    FkOwner::Target
                }
            });
            let holder_kind = match fk_owner {
                FkOwner::Source => route.source_kind.as_str(),
                FkOwner::Target => route.target_kind.as_str(),
            };
            let holder = ONTOLOGY
                .get_node(holder_kind)
                .unwrap_or_else(|| panic!("unknown FK holder node '{holder_kind}'"));
            let holder_table = t(&holder.destination_table);
            let tp_expr = if holder.has_traversal_path {
                "traversal_path"
            } else {
                "'' AS traversal_path"
            };
            let (source_expr, target_expr) = match fk_owner {
                FkOwner::Source => (
                    "id AS source_id".to_string(),
                    format!("{fk_col} AS target_id"),
                ),
                FkOwner::Target => (
                    format!("{fk_col} AS source_id"),
                    "id AS target_id".to_string(),
                ),
            };
            let mut preds = vec![format!("{fk_col} IS NOT NULL"), format!("{fk_col} != 0")];
            if let Some(type_col) = route.fk_type_column.as_deref()
                && !route.fk_type_values.is_empty()
            {
                let vals = route
                    .fk_type_values
                    .iter()
                    .map(|v| format!("'{v}'"))
                    .collect::<Vec<_>>()
                    .join(", ");
                preds.push(format!("{type_col} IN ({vals})"));
            }
            let sql = format!(
                "SELECT {tp_expr}, '{relationship_kind}' AS relationship_kind, \
                 '{src}' AS source_kind, {source_expr}, \
                 '{tgt}' AS target_kind, {target_expr} \
                 FROM {holder_table} FINAL WHERE {}",
                preds.join(" AND "),
                src = route.source_kind,
                tgt = route.target_kind,
            );
            let edge_tbl = t(&route.destination_table);
            let leak_check_sql = format!(
                "SELECT count() AS c FROM {edge_tbl} FINAL \
                 WHERE relationship_kind = '{relationship_kind}' \
                 AND source_kind = '{src}' AND target_kind = '{tgt}'",
                src = route.source_kind,
                tgt = route.target_kind,
            );
            sources.push(EdgeCheckSource::ForeignKey {
                sql,
                leak_check_sql,
            });
        } else {
            let key = (
                route.destination_table.clone(),
                route.source_kind.clone(),
                route.target_kind.clone(),
            );
            if edge_table_queries.insert(key.clone()) {
                let conds = [
                    format!("relationship_kind = '{relationship_kind}'"),
                    format!("source_kind = '{}'", key.1),
                    format!("target_kind = '{}'", key.2),
                ];
                sources.push(edge_table_source(&key.0, &conds));
            }
        }
    }

    if sources.is_empty() {
        let tables = match (from, to) {
            (Some(f), Some(t_kind)) => ONTOLOGY
                .edge_table_for_variant(relationship_kind, f, t_kind)
                .into_iter()
                .collect(),
            (None, None) => ONTOLOGY.edge_tables_for_relationship(relationship_kind),
            _ => unreachable!(),
        };
        for table in tables {
            let mut conds = vec![format!("relationship_kind = '{relationship_kind}'")];
            if let (Some(f), Some(t_kind)) = (from, to) {
                conds.push(format!("source_kind = '{f}'"));
                conds.push(format!("target_kind = '{t_kind}'"));
            }
            sources.push(edge_table_source(&table, &conds));
        }
    }

    sources
}

fn edge_table_source(table: &str, conds: &[String]) -> EdgeCheckSource {
    let select = |table: &str| {
        format!(
            "SELECT * FROM {} FINAL WHERE {} ORDER BY traversal_path, source_id, target_id, source_table, origin_id, origin_sub_id",
            t(table),
            conds.join(" AND ")
        )
    };
    EdgeCheckSource::EdgeTable {
        sql: select(table),
        copies: ONTOLOGY
            .reordered_tables()
            .iter()
            .filter(|copy| copy.source == table)
            .map(|copy| select(&copy.name))
            .collect(),
    }
}

pub(crate) fn edge_table(relationship_kind: &str, source_kind: &str, target_kind: &str) -> String {
    t(ONTOLOGY
        .edge_table_for_variant(relationship_kind, source_kind, target_kind)
        .unwrap())
}

pub async fn assert_node_count(ctx: &TestContext, table: &str, expected: usize) {
    let table = t(table);
    let result = ctx.query(&format!("SELECT 1 FROM {table} FINAL")).await;
    let actual = result.first().map_or(0, |b| b.num_rows());
    assert_eq!(
        actual, expected,
        "expected {expected} rows in {table}, got {actual}"
    );
}

pub async fn assert_edge_count(
    ctx: &TestContext,
    relationship_kind: &str,
    source_kind: &str,
    target_kind: &str,
    expected: usize,
) {
    let edge_table = edge_table(relationship_kind, source_kind, target_kind);
    let query = format!(
        "SELECT source_id, target_id FROM {edge_table} FINAL \
         WHERE relationship_kind = '{relationship_kind}' \
         AND source_kind = '{source_kind}' AND target_kind = '{target_kind}'"
    );
    let result = ctx.query(&query).await;
    assert!(
        !result.is_empty(),
        "{relationship_kind} edges from {source_kind} to {target_kind} should exist"
    );
    assert_eq!(
        result[0].num_rows(),
        expected,
        "expected {expected} {relationship_kind} edges from {source_kind} to {target_kind}"
    );
}

pub async fn assert_edge_count_for_traversal_path(
    ctx: &TestContext,
    relationship_kind: &str,
    source_kind: &str,
    target_kind: &str,
    traversal_path: &TraversalPath,
    expected: usize,
) {
    let edge_table = edge_table(relationship_kind, source_kind, target_kind);
    let query = format!(
        "SELECT 1 FROM {edge_table} FINAL \
         WHERE relationship_kind = '{relationship_kind}' \
         AND source_kind = '{source_kind}' AND target_kind = '{target_kind}' \
         AND traversal_path = '{traversal_path}'"
    );
    let result = ctx.query(&query).await;
    let actual = result.first().map_or(0, |b| b.num_rows());
    assert_eq!(
        actual, expected,
        "expected {expected} {relationship_kind} edges ({source_kind} → {target_kind}) \
         with traversal_path '{traversal_path}', got {actual}"
    );
}

pub async fn assert_edges_have_traversal_path(
    ctx: &TestContext,
    relationship_kind: &str,
    source_kind: &str,
    target_kind: &str,
    expected_traversal_path: &TraversalPath,
    expected_count: usize,
) {
    let edge_table = edge_table(relationship_kind, source_kind, target_kind);
    let query = format!(
        "SELECT traversal_path FROM {edge_table} FINAL \
         WHERE relationship_kind = '{relationship_kind}' \
         AND source_kind = '{source_kind}' AND target_kind = '{target_kind}'"
    );
    let result = ctx.query(&query).await;
    assert!(
        !result.is_empty(),
        "{relationship_kind} edges from {source_kind} to {target_kind} should exist"
    );
    let batch = &result[0];
    assert_eq!(
        batch.num_rows(),
        expected_count,
        "expected {expected_count} {relationship_kind} edges from {source_kind} to {target_kind}"
    );
    let paths = ArrowUtils::get_column_by_name::<StringArray>(batch, "traversal_path")
        .expect("traversal_path column");
    for i in 0..batch.num_rows() {
        assert_eq!(
            paths.value(i),
            expected_traversal_path.as_str(),
            "{relationship_kind} edge row {i} should have traversal_path '{expected_traversal_path}'"
        );
    }
}

pub async fn assert_edge_tags(
    ctx: &TestContext,
    relationship_kind: &str,
    source_kind: &str,
    target_kind: &str,
    tag_column: &str,
    expected_tags: &[&str],
) {
    let edge_table = edge_table(relationship_kind, source_kind, target_kind);
    let query = format!(
        "SELECT {tag_column} FROM {edge_table} FINAL \
         WHERE relationship_kind = '{relationship_kind}' \
         AND source_kind = '{source_kind}' AND target_kind = '{target_kind}' \
         ORDER BY source_id, target_id"
    );
    let result = ctx.query(&query).await;
    assert!(
        !result.is_empty(),
        "{relationship_kind} edges from {source_kind} to {target_kind} should exist"
    );
    let expected: BTreeSet<&str> = expected_tags.iter().copied().collect();
    let batch = &result[0];
    for i in 0..batch.num_rows() {
        let tags: BTreeSet<String> = ArrowUtils::get_string_list(batch, tag_column, i)
            .into_iter()
            .collect();
        let tags_ref: BTreeSet<&str> = tags.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            tags_ref, expected,
            "{relationship_kind} edge row {i}: expected {tag_column} = {expected:?}, got {tags_ref:?}"
        );
    }
}

pub async fn assert_edge_tags_by_source(
    ctx: &TestContext,
    relationship_kind: &str,
    source_kind: &str,
    target_kind: &str,
    tag_column: &str,
    expected: &[(i64, &[&str])],
) {
    let edge_table = edge_table(relationship_kind, source_kind, target_kind);
    let query = format!(
        "SELECT source_id, {tag_column} FROM {edge_table} FINAL \
         WHERE relationship_kind = '{relationship_kind}' \
         AND source_kind = '{source_kind}' AND target_kind = '{target_kind}' \
         ORDER BY source_id"
    );
    let result = ctx.query(&query).await;
    assert!(
        !result.is_empty(),
        "{relationship_kind} edges from {source_kind} to {target_kind} should exist"
    );

    let batch = &result[0];
    let source_ids = ArrowUtils::get_column_by_name::<arrow::array::Int64Array>(batch, "source_id")
        .expect("source_id column");

    for &(sid, tags) in expected {
        let row = (0..batch.num_rows()).find(|&i| source_ids.value(i) == sid);
        let row = row
            .unwrap_or_else(|| panic!("{relationship_kind} edge with source_id={sid} not found"));
        let actual: BTreeSet<String> = ArrowUtils::get_string_list(batch, tag_column, row)
            .into_iter()
            .collect();
        let expected_set: BTreeSet<&str> = tags.iter().copied().collect();
        let actual_ref: BTreeSet<&str> = actual.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            actual_ref, expected_set,
            "{relationship_kind} edge source_id={sid}: expected {tag_column} = {expected_set:?}, got {actual_ref:?}"
        );
    }
}

pub async fn assert_edge_tags_by_target(
    ctx: &TestContext,
    relationship_kind: &str,
    source_kind: &str,
    target_kind: &str,
    tag_column: &str,
    expected: &[(i64, &[&str])],
) {
    let edge_table = edge_table(relationship_kind, source_kind, target_kind);
    let query = format!(
        "SELECT target_id, {tag_column} FROM {edge_table} FINAL \
         WHERE relationship_kind = '{relationship_kind}' \
         AND source_kind = '{source_kind}' AND target_kind = '{target_kind}' \
         ORDER BY target_id"
    );
    let result = ctx.query(&query).await;
    assert!(
        !result.is_empty(),
        "{relationship_kind} edges from {source_kind} to {target_kind} should exist"
    );

    let batch = &result[0];
    let target_ids = ArrowUtils::get_column_by_name::<arrow::array::Int64Array>(batch, "target_id")
        .expect("target_id column");

    for &(tid, tags) in expected {
        let row = (0..batch.num_rows()).find(|&i| target_ids.value(i) == tid);
        let row = row
            .unwrap_or_else(|| panic!("{relationship_kind} edge with target_id={tid} not found"));
        let actual: BTreeSet<String> = ArrowUtils::get_string_list(batch, tag_column, row)
            .into_iter()
            .collect();
        let expected_set: BTreeSet<&str> = tags.iter().copied().collect();
        let actual_ref: BTreeSet<&str> = actual.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            actual_ref, expected_set,
            "{relationship_kind} edge target_id={tid}: expected {tag_column} = {expected_set:?}, got {actual_ref:?}"
        );
    }
}
