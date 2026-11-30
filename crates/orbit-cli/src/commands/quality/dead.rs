use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::Result;
use duckdb_client::{i64_column, sql_lit, string_column};

use super::git::commit_files;
use super::graph::{CALLS_CTE, DEFINITIONS_CTE, Graph, test_code};
use super::layers;

#[derive(Debug, Clone)]
pub(super) struct Dead {
    pub(super) id: i64,
    pub(super) fqn: String,
    pub(super) name: String,
    pub(super) file: String,
    pub(super) loc: String,
}

pub(super) enum DeadScope<'a> {
    All,
    Ids(&'a HashSet<i64>),
    Names(&'a HashSet<String>),
}

/// Functions nothing refers to. A function counts as referenced when the
/// graph has a call, import, or extension edge to it, or when its name
/// appears anywhere else in the commit's tracked files. Only `Function`
/// definitions are checked: a call through a receiver or an interface often
/// has no edge to its method. Test code (by path) and the repository's
/// `dead.ignore` names and paths are left out.
pub(super) fn dead_functions(
    graph: &Graph,
    repo: &Path,
    config: &layers::DeadConfig,
    scope: DeadScope,
) -> Result<Vec<Dead>> {
    let filter = match scope {
        DeadScope::All => String::new(),
        DeadScope::Ids(ids) if ids.is_empty() => return Ok(Vec::new()),
        DeadScope::Ids(ids) => format!(
            "AND d.id IN ({})",
            ids.iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        DeadScope::Names(names) if names.is_empty() => return Ok(Vec::new()),
        DeadScope::Names(names) => format!(
            "AND d.name IN ({})",
            names
                .iter()
                .map(|n| sql_lit(n))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    let commit = graph.params[1].as_str().unwrap_or("HEAD").to_string();
    let sql = format!(
        "WITH {DEFINITIONS_CTE}, {CALLS_CTE},
referenced AS (
  SELECT target_id AS id FROM c
  UNION SELECT target_id FROM gl_edge
  WHERE target_kind = 'Definition' AND relationship_kind IN ('CALLS', 'IMPORTS', 'EXTENDS')
),
names AS (SELECT name, CAST(count(*) AS BIGINT) AS defs FROM d GROUP BY name)
SELECT d.id, d.fqn, d.name, d.file_path AS file, CAST(d.start_line AS BIGINT) AS line, n.defs
FROM d JOIN names n ON n.name = d.name
WHERE d.definition_type = 'Function'
  AND d.id NOT IN (SELECT id FROM referenced)
  {filter}
  AND NOT {}
ORDER BY d.file_path, d.start_line",
        test_code("d.file_path", "d.fqn")
    );
    let batches = graph.query(&sql)?;
    let ids = i64_column(&batches, "id");
    let fqns = string_column(&batches, "fqn");
    let names = string_column(&batches, "name");
    let files = string_column(&batches, "file");
    let lines = i64_column(&batches, "line");
    let defs = i64_column(&batches, "defs");
    let candidates: Vec<usize> = (0..ids.len())
        .filter(|&i| !config.ignores(&names[i], &files[i]))
        .collect();
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let wanted: HashSet<&str> = candidates.iter().map(|&i| names[i].as_str()).collect();
    let mentions = count_identifiers(&commit_files(repo, &commit)?, &wanted);
    Ok(candidates
        .into_iter()
        .filter(|&i| mentions.get(names[i].as_str()).copied().unwrap_or(0) <= defs[i] as usize)
        .map(|i| Dead {
            id: ids[i],
            fqn: fqns[i].clone(),
            name: names[i].clone(),
            file: files[i].clone(),
            loc: format!("{}:{}", files[i], lines[i]),
        })
        .collect())
}

pub(super) fn count_identifiers(
    files: &HashMap<String, String>,
    wanted: &HashSet<&str>,
) -> HashMap<String, usize> {
    let mut counts: HashMap<String, usize> = HashMap::new();
    if wanted.is_empty() {
        return counts;
    }
    for text in files.values() {
        for token in text.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
            if wanted.contains(token) {
                *counts.entry(token.to_string()).or_insert(0) += 1;
            }
        }
    }
    counts
}
