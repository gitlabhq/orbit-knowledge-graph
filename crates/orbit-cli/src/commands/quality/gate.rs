use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};
use duckdb_client::{i64_column, sql_lit};

use super::cycles::Cycle;
use super::dead::Dead;
use super::git::{git, without_repo_git_env};
use super::graph::{DEFINITIONS_CTE, Graph, module_of};
use crate::workspace;

pub(super) fn resolve_commit(repo: &Path, base: &str) -> Result<String> {
    anyhow::ensure!(!base.starts_with('-'), "--diff takes a commit, not {base}");
    git(
        repo,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            &format!("{base}^{{commit}}"),
        ],
    )
    .ok()
    .map(|sha| sha.trim().to_string())
    .filter(|sha| !sha.is_empty())
    .with_context(|| format!("{base} is not a commit here; is it fetched?"))
}

pub(super) fn diff_ranges(repo: &Path, base: &str) -> Result<BTreeMap<String, Vec<(i64, i64)>>> {
    let range = format!("{}...HEAD", resolve_commit(repo, base)?);
    let diff = git(
        repo,
        &[
            "-c",
            "diff.noprefix=false",
            "-c",
            "diff.mnemonicPrefix=false",
            "-c",
            "core.quotePath=false",
            "diff",
            "-U0",
            "--no-color",
            "--no-ext-diff",
            "--end-of-options",
            &range,
        ],
    )
    .with_context(|| format!("failed to diff {base}...HEAD"))?;
    Ok(parse_diff(&diff))
}

pub(super) fn parse_diff(diff: &str) -> BTreeMap<String, Vec<(i64, i64)>> {
    let mut ranges: BTreeMap<String, Vec<(i64, i64)>> = BTreeMap::new();
    let mut file: Option<String> = None;
    let mut in_header = false;
    for line in diff.lines() {
        if line.starts_with("diff --git ") {
            in_header = true;
            file = None;
            continue;
        }
        if in_header {
            if let Some(path) = line.strip_prefix("+++ ") {
                file = path
                    .strip_prefix("b/")
                    .map(|p| p.trim_end_matches('\t').to_string());
                in_header = false;
            }
            continue;
        }
        let (Some(file), Some(hunk)) = (&file, line.strip_prefix("@@ ")) else {
            continue;
        };
        let Some(added) = hunk.split_whitespace().find(|part| part.starts_with('+')) else {
            continue;
        };
        let mut parts = added[1..].splitn(2, ',');
        let start: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        let count: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(1);
        let range = match count {
            0 => (start.max(1), start.max(1)),
            count => (start, start + count - 1),
        };
        ranges.entry(file.clone()).or_default().push(range);
    }
    ranges
}

pub(super) fn changed_definitions(
    graph: &Graph,
    ranges: &BTreeMap<String, Vec<(i64, i64)>>,
) -> Result<HashSet<i64>> {
    if ranges.is_empty() {
        return Ok(HashSet::new());
    }
    let values = ranges
        .iter()
        .flat_map(|(file, spans)| {
            spans
                .iter()
                .map(move |(start, end)| format!("({}, {start}, {end})", sql_lit(file)))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "WITH {DEFINITIONS_CTE}, hunks(file, hs, he) AS (VALUES {values})
SELECT DISTINCT d.id
FROM hunks h
JOIN d ON d.file_path = h.file AND d.start_line <= h.he AND d.end_line >= h.hs"
    );
    let batches = graph.query(&sql)?;
    Ok(i64_column(&batches, "id").into_iter().collect())
}

pub(super) struct BaseGraph {
    pub(super) repo: PathBuf,
    pub(super) scratch: tempfile::TempDir,
    pub(super) checkout: PathBuf,
    pub(super) project_id: i64,
    pub(super) commit_sha: String,
}

impl BaseGraph {
    pub(super) fn index(repo: &Path, base: &str) -> Result<Self> {
        let commit_sha = resolve_commit(repo, base)?;
        let merge_base = git(
            repo,
            &["merge-base", "--end-of-options", &commit_sha, "HEAD"],
        )
        .with_context(|| format!("{base} and HEAD share no history"))?
        .trim()
        .to_string();
        let scratch = tempfile::Builder::new()
            .prefix("orbit-quality-")
            .tempdir()?;
        let checkout = scratch.path().join("base");
        git(
            repo,
            &[
                "worktree",
                "add",
                "--detach",
                "--quiet",
                &checkout.to_string_lossy(),
                &merge_base,
            ],
        )?;
        let mut base = Self {
            repo: repo.to_path_buf(),
            checkout: dunce::canonicalize(&checkout)?,
            project_id: 0,
            commit_sha: merge_base,
            scratch,
        };
        let status = without_repo_git_env(&mut Command::new(std::env::current_exe()?))
            .args(["workspace", "index", "--db"])
            .arg(base.db_path())
            .arg(&base.checkout)
            .env("ORBIT_DATA_DIR", base.scratch.path().join("data"))
            .env("ORBIT_TELEMETRY_ENABLED", "false")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .status()
            .context("failed to index the base commit")?;
        anyhow::ensure!(
            status.success(),
            "indexing the base commit {} failed",
            base.commit_sha
        );
        base.project_id = workspace::git_info(&base.checkout)?.project_id;
        Ok(base)
    }

    pub(super) fn db_path(&self) -> PathBuf {
        self.scratch.path().join("base.duckdb")
    }

    pub(super) fn open(&self) -> Result<crate::database::GraphReader> {
        crate::database::GraphReader::open(Some(self.db_path()))
    }
}

impl Drop for BaseGraph {
    fn drop(&mut self) {
        let checkout = self.checkout.to_string_lossy();
        if git(&self.repo, &["worktree", "remove", "--force", &checkout]).is_err() {
            let _ = std::fs::remove_dir_all(&self.checkout);
            let _ = git(&self.repo, &["worktree", "prune"]);
        }
    }
}

/// Files git saw renamed between the base and HEAD, old path to new.
pub(super) struct Renames {
    pub(super) files: HashMap<String, String>,
}

impl Renames {
    pub(super) fn between(repo: &Path, base: &str, head: &str) -> Result<Self> {
        let output = git(
            repo,
            &[
                "diff",
                "-M",
                "--name-status",
                "-z",
                "--no-ext-diff",
                "--end-of-options",
                base,
                head,
            ],
        )?;
        Ok(Self::parse(&output))
    }

    pub(super) fn parse(output: &str) -> Self {
        let mut files = HashMap::new();
        let mut fields = output.split('\0').filter(|field| !field.is_empty());
        while let Some(status) = fields.next() {
            if status.starts_with('R') || status.starts_with('C') {
                let (Some(old), Some(new)) = (fields.next(), fields.next()) else {
                    break;
                };
                if status.starts_with('R') {
                    files.insert(old.to_string(), new.to_string());
                }
            } else {
                fields.next();
            }
        }
        Self { files }
    }

    pub(super) fn file(&self, path: &str) -> String {
        self.files
            .get(path)
            .cloned()
            .unwrap_or_else(|| path.to_string())
    }

    pub(super) fn module_map(
        &self,
        base_modules: &HashSet<String>,
        head_modules: &HashSet<String>,
        depth: Option<usize>,
    ) -> HashMap<String, String> {
        let mut targets_by_old: HashMap<String, HashSet<String>> = HashMap::new();
        for (old_file, new_file) in &self.files {
            let old_mod = module_of(old_file, depth);
            let new_mod = module_of(new_file, depth);
            if old_mod != new_mod {
                targets_by_old.entry(old_mod).or_default().insert(new_mod);
            }
        }
        let mut candidates: Vec<(String, String)> = targets_by_old
            .into_iter()
            .filter_map(|(old_mod, mut news)| {
                if news.len() != 1 {
                    return None;
                }
                let new_mod = news.drain().next()?;
                if head_modules.contains(&old_mod) || base_modules.contains(&new_mod) {
                    return None;
                }
                Some((old_mod, new_mod))
            })
            .collect();
        let mut target_counts: HashMap<String, usize> = HashMap::new();
        for (_, new_mod) in &candidates {
            *target_counts.entry(new_mod.clone()).or_insert(0) += 1;
        }
        candidates.retain(|(_, new_mod)| target_counts.get(new_mod).copied() == Some(1));
        candidates.into_iter().collect()
    }
}

pub(super) fn gate_violations(
    cycles: &[Cycle],
    base_modules: &HashSet<(String, String)>,
    dead: &[Dead],
    changed: &HashSet<i64>,
    base_dead: &HashSet<(String, String)>,
) -> Vec<String> {
    let mut violations = Vec::new();
    for cycle in cycles {
        for edge in &cycle.edges {
            if !base_modules.contains(&(edge.from.clone(), edge.to.clone())) {
                violations.push(format!(
                    "the change adds {} -> {}, which closes a cycle of {} modules: {}",
                    edge.from,
                    edge.to,
                    cycle.modules.len(),
                    edge.example
                ));
            }
        }
    }
    for function in dead {
        if changed.contains(&function.id)
            && !base_dead.contains(&(function.file.clone(), function.name.clone()))
        {
            violations.push(format!(
                "the change adds {} ({}), which nothing references",
                function.fqn, function.loc
            ));
        }
    }
    violations
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::super::cycles::ModuleEdge;
    use super::*;

    #[test]
    fn parse_diff_strips_trailing_tab_on_paths_with_spaces() {
        let diff = "diff --git a/my dir/app.py b/my dir/app.py\n--- a/my dir/app.py\t\n+++ b/my dir/app.py\t\n@@ -1,0 +2,2 @@\n+def f():\n+    return 1\n";
        let ranges = parse_diff(diff);
        assert_eq!(ranges["my dir/app.py"], vec![(2, 3)]);
    }

    #[test]
    fn parse_diff_ignores_plus_plus_plus_inside_hunk_content() {
        let diff = "diff --git a/x.rs b/x.rs\n--- a/x.rs\n+++ b/x.rs\n@@ -1,0 +2,2 @@\n+let s = \"++ /dev/null\";\n+++ /dev/null\n@@ -5,0 +8,2 @@\n+pub fn hidden_dead_fn() {}\n+let y = 1;\n";
        let ranges = parse_diff(diff);
        assert_eq!(ranges["x.rs"], vec![(2, 3), (8, 9)]);
    }

    #[test]
    fn parse_diff_reads_added_ranges_and_skips_deleted_files() {
        let diff = "diff --git a/x.rs b/x.rs\n--- a/x.rs\n+++ b/x.rs\n@@ -3,0 +4,2 @@ fn a\n+x\n+y\n@@ -10,2 +12,0 @@\n-z\ndiff --git a/gone.rs b/gone.rs\n--- a/gone.rs\n+++ /dev/null\n@@ -1,3 +0,0 @@\n";
        let ranges = parse_diff(diff);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges["x.rs"], vec![(4, 5), (12, 12)]);
    }

    fn cycle(edges: &[(&str, &str)]) -> Cycle {
        Cycle {
            modules: edges
                .iter()
                .flat_map(|(a, b)| [a.to_string(), b.to_string()])
                .collect(),
            edges: edges
                .iter()
                .map(|(from, to)| ModuleEdge {
                    from: from.to_string(),
                    to: to.to_string(),
                    refs: 1,
                    example: String::new(),
                    targets: BTreeSet::new(),
                })
                .collect(),
            moves: Vec::new(),
        }
    }

    fn dead(id: i64, name: &str) -> Dead {
        Dead {
            id,
            fqn: format!("m::{name}"),
            name: name.to_string(),
            file: "m.rs".to_string(),
            loc: String::new(),
        }
    }

    #[test]
    fn gate_reports_only_what_the_base_did_not_have() {
        let head = [
            cycle(&[("a", "b"), ("b", "a")]),
            cycle(&[("c", "d"), ("d", "c")]),
        ];
        let base_modules: HashSet<(String, String)> = [("a", "b"), ("b", "a"), ("c", "d")]
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect();
        let head_dead = [dead(1, "old"), dead(2, "new"), dead(3, "untouched")];
        let changed: HashSet<i64> = [1, 2].into();
        let base_dead: HashSet<(String, String)> = [("m.rs".to_string(), "old".to_string())].into();
        let violations = gate_violations(&head, &base_modules, &head_dead, &changed, &base_dead);
        assert_eq!(violations.len(), 2, "{violations:#?}");
        assert!(violations[0].contains("d -> c"));
        assert!(violations[1].contains("adds m::new"));
    }

    #[test]
    fn module_map_follows_pure_directory_renames_only() {
        let set = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<HashSet<_>>();
        let pure =
            Renames::parse("R100\0src/old/a.rs\0src/new/a.rs\0R100\0src/old/b.rs\0src/new/b.rs\0");
        let map = pure.module_map(
            &set(&["src/old", "src/caller"]),
            &set(&["src/new", "src/caller"]),
            None,
        );
        assert_eq!(map.get("src/old").map(String::as_str), Some("src/new"));

        let into_existing = Renames::parse("R100\0src/c/z.rs\0src/b/z.rs\0");
        let map = into_existing.module_map(
            &set(&["src/a", "src/b", "src/c"]),
            &set(&["src/a", "src/b"]),
            None,
        );
        assert!(map.is_empty());

        let partial = Renames::parse("R100\0src/old/a.rs\0src/new/a.rs\0");
        let map = partial.module_map(&set(&["src/old"]), &set(&["src/old", "src/new"]), None);
        assert!(map.is_empty());
    }

    #[test]
    fn renames_map_old_paths_to_new_ones() {
        let renames =
            Renames::parse("R100\0src/b/y.rs\0src/d/y.rs\0M\0src/lib.rs\0C100\0a.rs\0b.rs\0");
        assert_eq!(renames.file("src/b/y.rs"), "src/d/y.rs");
        assert_eq!(renames.file("src/lib.rs"), "src/lib.rs");
        assert_eq!(renames.file("a.rs"), "a.rs");
    }
}
