use std::path::Path;

use integration_testkit::cli::{init_repo_at, orbit_cmd, orbit_index, orbit_sql, rows};
use serde_json::Value;

const README: &str =
    "# Project\n\nSee [main](src/main.py), [guide](docs/guide.md) and [logo](assets/logo.png).\n";
const IMPORTS_BETWEEN_FILES: &str = "SELECT s.path AS source, t.path AS target, e.target_id = t.id AS targets_file_id \
     FROM gl_edge e JOIN gl_file s ON s.id = e.source_id JOIN gl_file t ON t.id = e.target_id \
     WHERE e.relationship_kind = 'IMPORTS' AND e.source_kind = 'File' AND e.target_kind = 'File' \
     ORDER BY source, target";
const GRAPH_TABLES: [&str; 4] = [
    "SELECT id, path, language FROM gl_file ORDER BY ALL",
    "SELECT id, name FROM gl_directory ORDER BY ALL",
    "SELECT id, fqn FROM gl_definition ORDER BY ALL",
    "SELECT source_id, source_kind, relationship_kind, target_id, target_kind FROM gl_edge ORDER BY ALL",
];

fn repo_with_links(root: &Path) {
    init_repo_at(
        &root.join("repo"),
        &[
            ("README.md", README),
            ("docs/guide.md", "# Guide\n"),
            ("src/main.py", "def main(): pass\n"),
            ("assets/logo.png", "png"),
        ],
    );
}

fn links_from_readme(data_dir: &Path) -> Vec<String> {
    let edges = orbit_sql(IMPORTS_BETWEEN_FILES, data_dir);
    rows(&edges)
        .into_iter()
        .filter(|row| row["source"] == "README.md")
        .map(|row| {
            assert_eq!(row["targets_file_id"], Value::Bool(true), "{row}");
            row["target"].as_str().unwrap().to_string()
        })
        .collect()
}

fn graph(data_dir: &Path) -> Vec<Value> {
    GRAPH_TABLES
        .iter()
        .map(|sql| orbit_sql(sql, data_dir))
        .collect()
}

fn assert_matches_fresh_index(repo: &Path, data_dir: &Path, step: &str) {
    let fresh = tempfile::TempDir::new().unwrap();
    assert!(orbit_index(repo, fresh.path()), "{step}: fresh index");
    assert_eq!(graph(data_dir), graph(fresh.path()), "{step}");
}

#[test]
fn markdown_links_to_files_of_any_language_and_survives_refresh() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    repo_with_links(workspace.path());
    let repo = workspace.path().join("repo");
    let dd = data_dir.path();

    assert!(orbit_index(&repo, dd));
    assert_eq!(
        links_from_readme(dd),
        ["assets/logo.png", "docs/guide.md", "src/main.py"]
    );

    std::fs::write(repo.join("src/main.py"), "def main(): return 1\n").unwrap();
    assert!(orbit_index(&repo, dd));
    assert_matches_fresh_index(&repo, dd, "target content changed");
    assert!(links_from_readme(dd).contains(&"src/main.py".to_string()));

    std::fs::write(repo.join("src/extra.py"), "def extra(): pass\n").unwrap();
    std::fs::write(
        repo.join("README.md"),
        format!("{README}[extra](src/extra.py)\n"),
    )
    .unwrap();
    assert!(orbit_index(&repo, dd));
    assert_matches_fresh_index(&repo, dd, "target added with link");
    assert!(links_from_readme(dd).contains(&"src/extra.py".to_string()));

    std::fs::write(repo.join("src/late.py"), "def late(): pass\n").unwrap();
    std::fs::write(
        repo.join("README.md"),
        format!("{README}[extra](src/extra.py)\n[late](src/late.py)\n"),
    )
    .unwrap();
    assert!(orbit_index(&repo, dd));
    assert_matches_fresh_index(&repo, dd, "link added to an existing target");

    std::fs::rename(repo.join("src/main.py"), repo.join("src/app.py")).unwrap();
    assert!(orbit_index(&repo, dd));
    assert_matches_fresh_index(&repo, dd, "target renamed");
    let links = links_from_readme(dd);
    assert!(!links.contains(&"src/main.py".to_string()), "{links:?}");

    std::fs::remove_file(repo.join("src/extra.py")).unwrap();
    assert!(orbit_index(&repo, dd));
    assert_matches_fresh_index(&repo, dd, "target removed");

    std::fs::write(
        repo.join("README.md"),
        format!("{README}[extra](src/extra.py)\n\nmore\n"),
    )
    .unwrap();
    assert!(orbit_index(&repo, dd));
    assert_matches_fresh_index(&repo, dd, "link source edited after its target was removed");
}

#[test]
fn new_markdown_family_links_to_files_that_were_already_indexed() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    init_repo_at(&repo, &[("src/main.py", "def main(): pass\n")]);
    let dd = data_dir.path();

    assert!(orbit_index(&repo, dd));
    std::fs::write(repo.join("README.md"), "[main](src/main.py)\n").unwrap();
    assert!(orbit_index(&repo, dd));

    assert_eq!(links_from_readme(dd), ["src/main.py"]);
    assert_matches_fresh_index(&repo, dd, "markdown family added");
}

fn markdown_file_count(repo: &Path, data_dir: &Path) -> u64 {
    let out = orbit_cmd()
        .args(["workspace", "index", "-s", repo.to_str().unwrap()])
        .env("ORBIT_DATA_DIR", data_dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let summary: Value = serde_json::from_slice(&out.stdout).unwrap();
    summary["detailed"]
        .as_array()
        .unwrap()
        .iter()
        .find(|family| family["family"] == "markdown")
        .map(|family| family["files"].as_u64().unwrap())
        .expect("markdown family in summary")
}

#[test]
fn markdown_file_count_ignores_link_targets_after_refresh() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    init_repo_at(
        &repo,
        &[
            ("README.md", README),
            ("src/main.py", "def main(): pass\n"),
            ("src/extra.py", "def extra(): pass\n"),
        ],
    );
    let dd = data_dir.path();

    assert_eq!(markdown_file_count(&repo, dd), 1);
    std::fs::write(repo.join("src/main.py"), "def main(): return 1\n").unwrap();
    assert_eq!(markdown_file_count(&repo, dd), 1);
    std::fs::remove_file(repo.join("src/extra.py")).unwrap();
    assert_eq!(markdown_file_count(&repo, dd), 1);
}
