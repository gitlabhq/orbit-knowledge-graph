use anyhow::{Context, Result};
use duckdb_client::search::excluded_path_predicate;
use duckdb_client::{DuckDbClient, i64_column, sql_lit, string_column};
use serde_json::Value;

pub(super) struct Graph<'a> {
    pub(super) client: &'a DuckDbClient,
    pub(super) params: [Value; 2],
}

impl Graph<'_> {
    pub(super) fn query(&self, sql: &str) -> Result<Vec<arrow::array::RecordBatch>> {
        self.client
            .query_arrow_json(sql, &self.params)
            .with_context(|| format!("quality query failed: {}", sql.lines().next().unwrap_or("")))
    }
}

/// Test and vendored code: the shared search corpus policy by path, plus the
/// repository's `test_paths` globs and `test_symbols` patterns on the fqn.
pub(super) fn test_code(path: &str, fqn: &str) -> String {
    let Some(TestCode { paths, symbols }) = TEST_CODE.get() else {
        return format!("COALESCE({}, FALSE)", excluded_path_predicate(path));
    };
    let paths = paths
        .iter()
        .map(|glob| format!(" OR {path} GLOB {}", sql_lit(glob)));
    let symbols = symbols
        .iter()
        .map(|re| format!(" OR regexp_matches({fqn}, {})", sql_lit(re)));
    format!(
        "(COALESCE({}, FALSE){})",
        excluded_path_predicate(path),
        paths.chain(symbols).collect::<String>()
    )
}

pub(super) struct TestCode {
    pub(super) paths: Vec<String>,
    pub(super) symbols: Vec<String>,
}

pub(super) static TEST_CODE: std::sync::OnceLock<TestCode> = std::sync::OnceLock::new();

pub(super) const DEFINITIONS_CTE: &str = "d AS (
  SELECT id, fqn, name, definition_type, file_path, start_line, end_line
  FROM gl_definition WHERE project_id = ?1 AND commit_sha = ?2
)";

pub(super) const CALLS_CTE: &str = "imp AS (
  SELECT i.id AS imp_id, i.file_path, i.start_line, e.target_id
  FROM gl_edge e
  JOIN gl_imported_symbol i ON i.id = e.source_id AND i.project_id = ?1 AND i.commit_sha = ?2
  JOIN d t ON t.id = e.target_id
  WHERE e.relationship_kind = 'IMPORTS'
),
c AS (
  SELECT e.source_id, e.target_id FROM gl_edge e
  JOIN d s ON s.id = e.source_id JOIN d t ON t.id = e.target_id
  WHERE e.relationship_kind IN ('CALLS', 'EXTENDS') AND e.source_kind = 'Definition' AND e.target_kind = 'Definition'
  UNION
  SELECT e.source_id, imp.target_id FROM gl_edge e JOIN imp ON imp.imp_id = e.target_id
  WHERE e.relationship_kind = 'CALLS' AND e.source_kind = 'Definition' AND e.target_kind = 'ImportedSymbol'
)";

pub(super) fn module_of(path: &str, depth: Option<usize>) -> String {
    let dir = match path.rsplit_once('/') {
        Some((dir, _)) => dir,
        None => ".",
    };
    match depth {
        Some(depth) if dir != "." => dir.split('/').take(depth).collect::<Vec<_>>().join("/"),
        _ => dir.to_string(),
    }
}

/// Symbols each file uses, from the graph: the paths it imports, and the
/// definitions its code calls or extends wherever the graph resolved them.
pub(super) fn all_modules(
    graph: &Graph,
    depth: Option<usize>,
) -> Result<std::collections::HashSet<String>> {
    let sql = "SELECT DISTINCT path FROM gl_file WHERE project_id = ?1 AND commit_sha = ?2";
    let batches = graph.query(sql)?;
    Ok(string_column(&batches, "path")
        .into_iter()
        .map(|path| module_of(&path, depth))
        .collect())
}

pub(super) fn used_symbols(graph: &Graph) -> Result<Vec<(String, String, i64)>> {
    let sql = format!(
        "WITH {DEFINITIONS_CTE}
SELECT i.file_path AS file, i.import_path AS symbol, CAST(min(i.start_line) AS BIGINT) AS line
FROM gl_imported_symbol i
WHERE i.project_id = ?1 AND i.commit_sha = ?2 AND i.import_path <> ''
  AND NOT {imp_file_test}
  AND NOT EXISTS (
    SELECT 1 FROM d m
    WHERE m.file_path = i.file_path
      AND i.start_line BETWEEN m.start_line AND m.end_line
      AND {in_test}
  )
GROUP BY i.file_path, i.import_path
UNION ALL
SELECT i.file_path, t.fqn, CAST(min(i.start_line) AS BIGINT)
FROM gl_edge e
JOIN gl_imported_symbol i ON i.id = e.source_id AND i.project_id = ?1 AND i.commit_sha = ?2
JOIN d t ON t.id = e.target_id
WHERE e.relationship_kind = 'IMPORTS'
  AND NOT {imp_file_test}
  AND NOT EXISTS (
    SELECT 1 FROM d m
    WHERE m.file_path = i.file_path
      AND i.start_line BETWEEN m.start_line AND m.end_line
      AND {in_test}
  )
GROUP BY i.file_path, t.fqn
UNION ALL
SELECT s.file_path, t.fqn, CAST(min(s.start_line) AS BIGINT)
FROM gl_edge e JOIN d s ON s.id = e.source_id JOIN d t ON t.id = e.target_id
WHERE e.relationship_kind IN ('CALLS', 'EXTENDS') AND e.source_kind = 'Definition' AND e.target_kind = 'Definition'
  AND s.file_path <> t.file_path
  AND NOT {src_test}
GROUP BY s.file_path, t.fqn
UNION ALL
SELECT f.path, t.fqn, CAST(1 AS BIGINT)
FROM gl_edge e
JOIN gl_file f ON f.id = e.source_id AND f.project_id = ?1 AND f.commit_sha = ?2
JOIN d t ON t.id = e.target_id
WHERE e.relationship_kind = 'CALLS' AND e.source_kind = 'File' AND e.target_kind = 'Definition'
  AND f.path <> t.file_path
  AND NOT {file_test}
GROUP BY f.path, t.fqn
ORDER BY file, line",
        imp_file_test = test_code("i.file_path", "''"),
        in_test = test_code("m.file_path", "m.fqn"),
        src_test = test_code("s.file_path", "s.fqn"),
        file_test = test_code("f.path", "''"),
    );
    let batches = graph.query(&sql)?;
    let files = string_column(&batches, "file");
    let symbols = string_column(&batches, "symbol");
    let lines = i64_column(&batches, "line");
    Ok((0..files.len())
        .map(|i| (files[i].clone(), symbols[i].clone(), lines[i]))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn module_of_truncates_to_depth() {
        assert_eq!(module_of("crates/a/src/b/c.rs", None), "crates/a/src/b");
        assert_eq!(module_of("crates/a/src/b/c.rs", Some(2)), "crates/a");
        assert_eq!(module_of("main.go", Some(2)), ".");
        assert_eq!(module_of("main.go", None), ".");
    }
}
