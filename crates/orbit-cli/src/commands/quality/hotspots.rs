use std::collections::HashMap;
use std::path::Path;

use anyhow::Result;
use duckdb_client::{i64_column, string_column};

use super::git::git;
use super::graph::{CALLS_CTE, DEFINITIONS_CTE, Graph, test_code};

#[derive(Debug)]
pub(super) struct Hotspot {
    pub(super) fqn: String,
    pub(super) kind: String,
    pub(super) loc: String,
    pub(super) callers: i64,
    pub(super) files: i64,
    pub(super) churn: Option<usize>,
}

pub(super) fn hotspots(graph: &Graph, repo: &Path, limit: usize) -> Result<Vec<Hotspot>> {
    let sql = format!(
        "WITH {DEFINITIONS_CTE}, {CALLS_CTE}
SELECT t.fqn, t.definition_type AS kind, t.file_path AS file, CAST(t.start_line AS BIGINT) AS line,
       CAST(count(DISTINCT s.id) AS BIGINT) AS callers, CAST(count(DISTINCT s.file_path) AS BIGINT) AS files
FROM c JOIN d s ON s.id = c.source_id JOIN d t ON t.id = c.target_id
WHERE s.file_path <> t.file_path AND NOT {} AND NOT {}
GROUP BY t.id, t.fqn, t.definition_type, t.file_path, t.start_line
ORDER BY files DESC, callers DESC, t.fqn
LIMIT {limit}",
        test_code("s.file_path", "s.fqn"),
        test_code("t.file_path", "t.fqn")
    );
    let batches = graph.query(&sql)?;
    let churn = file_churn(repo);
    let fqns = string_column(&batches, "fqn");
    let kinds = string_column(&batches, "kind");
    let files = string_column(&batches, "file");
    let lines = i64_column(&batches, "line");
    let callers = i64_column(&batches, "callers");
    let caller_files = i64_column(&batches, "files");
    Ok((0..fqns.len())
        .map(|i| Hotspot {
            fqn: fqns[i].clone(),
            kind: kinds[i].clone(),
            loc: format!("{}:{}", files[i], lines[i]),
            callers: callers[i],
            files: caller_files[i],
            churn: churn
                .as_ref()
                .map(|churn| churn.get(&files[i]).copied().unwrap_or(0)),
        })
        .collect())
}

pub(super) fn file_churn(repo: &Path) -> Option<HashMap<String, usize>> {
    let commits = git(repo, &["rev-list", "--count", "--since=90.days", "HEAD"]).ok()?;
    if commits.trim().parse::<usize>().unwrap_or(0) < 2 {
        return None;
    }
    let output = git(
        repo,
        &["log", "--since=90.days", "--format=", "--name-only"],
    )
    .ok()?;
    let mut churn = HashMap::new();
    for line in output.lines().filter(|line| !line.is_empty()) {
        *churn.entry(line.to_string()).or_insert(0) += 1;
    }
    Some(churn)
}
