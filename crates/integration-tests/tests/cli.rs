use std::collections::BTreeSet;

#[path = "cli/background_index.rs"]
mod background_index;
#[path = "cli/refresh.rs"]
mod refresh;
#[path = "cli/revisions.rs"]
mod revisions;
#[path = "cli/schema_rebuild.rs"]
mod schema_rebuild;

use integration_testkit::cli::{
    create_test_repo, git, init_repo_at, orbit_cmd, orbit_index, orbit_sql, rows, rows_where,
    sorted_ids,
};
use serde_json::{Value, json};

const FILES_FULL: &str = "SELECT id, name, path, branch, commit_sha FROM gl_file WHERE name IS NOT NULL ORDER BY path LIMIT 50";
const FILES_SIMPLE: &str =
    "SELECT id, name, path FROM gl_file WHERE name IS NOT NULL ORDER BY path LIMIT 50";

#[test]
fn worktree_tracking() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    let main_sha = git(&repo.path, &["rev-parse", "HEAD"]);
    let main_branch = git(&repo.path, &["symbolic-ref", "--short", "HEAD"]);

    let wt_feat = repo.workspace_path.join("wt-feat");
    git(
        &repo.path,
        &[
            "worktree",
            "add",
            "-b",
            "feature/tests",
            wt_feat.to_str().unwrap(),
        ],
    );
    std::fs::write(wt_feat.join("src/tests.py"), "def test_hello(): pass\n").unwrap();
    git(&wt_feat, &["add", "-A"]);
    git(&wt_feat, &["commit", "-m", "add tests"]);
    let feat_sha = git(&wt_feat, &["rev-parse", "HEAD"]);

    let wt_fix = repo.workspace_path.join("wt-fix");
    git(
        &repo.path,
        &[
            "worktree",
            "add",
            "-b",
            "fix/utils",
            wt_fix.to_str().unwrap(),
            &main_sha,
        ],
    );
    std::fs::write(wt_fix.join("src/utils.py"), "def patched(): return True\n").unwrap();
    git(&wt_fix, &["add", "-A"]);
    git(&wt_fix, &["commit", "-m", "patch utils"]);
    let fix_sha = git(&wt_fix, &["rev-parse", "HEAD"]);

    let dd = data_dir.path();
    assert!(orbit_index(&repo.path, dd));
    assert!(orbit_index(&wt_feat, dd));
    assert!(orbit_index(&wt_fix, dd));

    let files = orbit_sql(FILES_FULL, dd);

    assert!(!rows_where(&files, "branch", &main_branch).is_empty());
    assert!(!rows_where(&files, "branch", "feature/tests").is_empty());
    assert!(!rows_where(&files, "branch", "fix/utils").is_empty());

    assert!(!rows_where(&files, "commit_sha", &main_sha).is_empty());
    assert!(!rows_where(&files, "commit_sha", &feat_sha).is_empty());
    assert!(!rows_where(&files, "commit_sha", &fix_sha).is_empty());

    assert_eq!(rows_where(&files, "name", "tests.py").len(), 1);
    assert_eq!(rows_where(&files, "name", "main.py").len(), 3);

    let edges = orbit_sql(
        "SELECT source_id, target_id FROM gl_edge WHERE relationship_kind = 'DEFINES' LIMIT 1",
        dd,
    );
    assert!(
        !rows(&edges).is_empty(),
        "expected at least one DEFINES edge"
    );
}

#[test]
fn concurrent_readers() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let children: Vec<_> = (0..5)
        .map(|_| {
            orbit_cmd()
                .args(["workspace", "sql", "-F", "json", FILES_SIMPLE])
                .env("ORBIT_DATA_DIR", data_dir.path())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();

    let results: Vec<Value> = children
        .into_iter()
        .map(|c| {
            let out = c.wait_with_output().unwrap();
            assert!(out.status.success());
            serde_json::from_slice(&out.stdout).unwrap()
        })
        .collect();

    let baseline = sorted_ids(&results[0]);
    for r in &results[1..] {
        assert_eq!(baseline, sorted_ids(r));
    }
}

#[test]
fn gitlab_hook_recognizes_the_separate_manifest() {
    use std::io::Write;

    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    let invoke = || {
        let mut child = orbit_cmd()
            .args(["hook-guard", "search", "--gitlab"])
            .env("ORBIT_DATA_DIR", data_dir.path())
            .env("ORBIT_TELEMETRY_DISABLED", "1")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(
            child.stdin.take().unwrap(),
            "{}",
            json!({
                "cwd": repo.path,
                "tool_name": "Bash",
                "tool_input": {"command": "glab mr view 42"}
            })
        )
        .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        output.stdout
    };
    assert!(invoke().is_empty());
    assert!(orbit_index(&repo.path, data_dir.path()));
    assert!(!data_dir.path().join("graph.duckdb").exists());
    let output: Value = serde_json::from_slice(&invoke()).unwrap();
    assert_eq!(output["hookSpecificOutput"]["hookEventName"], "PreToolUse");
    assert!(
        output["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("orbit")
    );
}

#[test]
fn reader_during_writer() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let mut child = orbit_cmd()
        .args(["workspace", "index", repo.path.to_str().unwrap()])
        .env("ORBIT_DATA_DIR", data_dir.path())
        .spawn()
        .unwrap();

    std::thread::sleep(std::time::Duration::from_millis(50));

    let result = orbit_sql(FILES_SIMPLE, data_dir.path());
    assert!(!rows(&result).is_empty());

    assert!(child.wait().unwrap().success());
}

#[test]
fn concurrent_writers() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let children: Vec<_> = (0..2)
        .map(|_| {
            orbit_cmd()
                .args(["workspace", "index", repo.path.to_str().unwrap()])
                .env("ORBIT_DATA_DIR", data_dir.path())
                .spawn()
                .unwrap()
        })
        .collect();

    let mut ok = 0;
    for mut c in children {
        if c.wait().unwrap().success() {
            ok += 1;
        }
    }
    assert_eq!(
        ok, 2,
        "both writers should complete under the revision lock"
    );

    let result = orbit_sql(FILES_SIMPLE, data_dir.path());
    assert!(!rows(&result).is_empty());
}

#[test]
fn reindex_idempotent() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();

    assert!(orbit_index(&repo.path, data_dir.path()));
    assert!(orbit_index(&repo.path, data_dir.path()));

    let result = orbit_sql(FILES_SIMPLE, data_dir.path());
    assert_eq!(rows(&result).len(), 2);
}

#[test]
fn incremental_index_follows_the_working_tree() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    let write = |path: &str, text: &str| std::fs::write(repo.join(path), text).unwrap();
    init_repo_at(
        repo,
        &[
            ("Cargo.toml", "[package]\nname = \"demo\"\n"),
            ("lib/greeter.rb", "class Greeter\nend\n"),
            ("src/lib.rs", "pub fn helper() {}\n"),
        ],
    );
    let names = |sql: &str| -> Vec<String> {
        assert!(orbit_index(repo, data.path()));
        let path = repo.to_str().unwrap();
        let mut sql_cmd = orbit_cmd();
        sql_cmd.args(["workspace", "sql", "-F", "json", "--repo", path, sql]);
        let out = sql_cmd.env("ORBIT_DATA_DIR", data.path()).output().unwrap();
        let found: Value = serde_json::from_slice(&out.stdout).unwrap();
        rows(&found)
            .iter()
            .map(|r| r["n"].as_str().unwrap().to_string())
            .collect()
    };
    let definitions = "SELECT fqn AS n FROM gl_definition ORDER BY fqn";
    assert_eq!(names(definitions), ["Greeter", "helper"]);
    write("src/lib.rs", "pub fn helper() {}\npub fn draft() {}\n");
    assert_eq!(names(definitions), ["Greeter", "draft", "helper"]);
    git(repo, &["mv", "src/lib.rs", "src/main.rs"]);
    std::fs::create_dir_all(repo.join("py")).unwrap();
    write("py/mod.py", "def py_fn():\n    pass\n");
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-qm", "rename, add python"]);
    assert_eq!(
        names(definitions),
        ["Greeter", "draft", "helper", "py.mod.py_fn"]
    );
    let files = "SELECT path AS n FROM gl_file ORDER BY path";
    assert_eq!(
        names(files),
        ["Cargo.toml", "lib/greeter.rb", "py/mod.py", "src/main.rs"]
    );
    std::fs::remove_file(repo.join("Cargo.toml")).unwrap();
    assert_eq!(names(files), ["lib/greeter.rb", "py/mod.py", "src/main.rs"]);
}

const MIXED_REPO: &[(&str, &str)] = &[
    (
        "lib/settings.rb",
        "class Settings\n  def self.load\n  end\nend\n",
    ),
    (
        "config/application.rb",
        "require \"rails\"\nrequire_relative \"../lib/settings\"\n\nmodule Demo\n  class Application\n    def boot\n      config.eager_load = true\n      Settings.load\n    end\n  end\nend\n",
    ),
    ("near.py", "def thing():\n    pass\n"),
    ("far.py", "def thing():\n    pass\n"),
    ("middle.py", "from far import *\n"),
    ("hub.py", "from near import *\nfrom middle import *\n"),
    ("app.py", "from hub import *\n\ndef run():\n    thing()\n"),
    ("README.md", "# demo\n"),
];

fn write_file(repo: &std::path::Path, path: &str, text: &str) {
    let path = repo.join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn graph_tables(data: &std::path::Path) -> Vec<Value> {
    [
        "gl_directory",
        "gl_file",
        "gl_definition",
        "gl_imported_symbol",
        "gl_edge",
    ]
    .iter()
    .map(|table| orbit_sql(&format!("SELECT * FROM {table} ORDER BY ALL"), data))
    .collect()
}

fn full_index_tables(repo: &std::path::Path) -> Vec<Value> {
    let full = tempfile::TempDir::new().unwrap();
    assert!(orbit_index(repo, full.path()));
    graph_tables(full.path())
}

#[test]
fn an_incremental_index_matches_a_full_index_of_the_same_tree() {
    let incremental = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, MIXED_REPO);
    let matches_a_full_index = |step: &str| {
        assert!(orbit_index(repo, incremental.path()));
        assert_eq!(
            graph_tables(incremental.path()),
            full_index_tables(repo),
            "{step}"
        );
    };

    matches_a_full_index("first index");
    write_file(
        repo,
        "lib/settings.rb",
        "class Settings\n  def self.load\n  end\n\n  def self.reload\n  end\nend\n",
    );
    matches_a_full_index("edit a required file");
    write_file(
        repo,
        "lib/tools/runner.rb",
        "class Runner\n  def go\n    Settings.reload\n  end\nend\n",
    );
    matches_a_full_index("add a file in a new directory");
    git(repo, &["mv", "near.py", "close.py"]);
    write_file(
        repo,
        "hub.py",
        "from close import *\nfrom middle import *\n",
    );
    matches_a_full_index("rename a file");
    std::fs::remove_file(repo.join("far.py")).unwrap();
    matches_a_full_index("remove a file");
    std::fs::remove_dir_all(repo.join("lib/tools")).unwrap();
    matches_a_full_index("remove a directory");
}

#[test]
fn a_refresh_matches_a_full_index_when_files_come_and_go() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, MIXED_REPO);
    assert!(orbit_index(repo, data.path()));
    std::thread::sleep(std::time::Duration::from_millis(1100));

    write_file(repo, "pkg/sub/deep.py", "def deep():\n    run()\n");
    git(repo, &["mv", "near.py", "close.py"]);
    write_file(
        repo,
        "hub.py",
        "from close import *\nfrom middle import *\n",
    );
    std::fs::remove_file(repo.join("far.py")).unwrap();
    let refreshed = orbit_cmd()
        .args(["refresh", repo.to_str().unwrap()])
        .env("ORBIT_DATA_DIR", data.path())
        .output()
        .unwrap();

    assert!(
        refreshed.status.success(),
        "{}",
        String::from_utf8_lossy(&refreshed.stderr)
    );
    assert_eq!(graph_tables(data.path()), full_index_tables(repo));
}

#[test]
fn indexes_and_refreshes_files_git_tracks_under_ignored_directories() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            (".gitignore", ".claude/\n"),
            ("app.py", "def app():\n    pass\n"),
        ],
    );
    write_file(repo, ".claude/skills/demo/SKILL.md", "# Demo\n\n## Usage\n");
    write_file(repo, ".claude/tool.py", "def tool():\n    pass\n");
    git(
        repo,
        &[
            "add",
            "--force",
            ".claude/skills/demo/SKILL.md",
            ".claude/tool.py",
        ],
    );
    git(repo, &["commit", "-qm", "track ignored files"]);
    write_file(repo, ".claude/local.py", "def local():\n    pass\n");
    let names = |sql: &str| -> Vec<String> {
        rows(&orbit_sql(sql, data.path()))
            .iter()
            .map(|row| row["n"].as_str().unwrap().to_string())
            .collect()
    };
    let files = "SELECT path AS n FROM gl_file ORDER BY path";
    let definitions = "SELECT fqn AS n FROM gl_definition ORDER BY fqn";

    assert!(orbit_index(repo, data.path()));
    assert_eq!(
        names(files),
        [
            ".claude/skills/demo/SKILL.md",
            ".claude/tool.py",
            ".gitignore",
            "app.py"
        ]
    );
    assert_eq!(
        names(definitions),
        [
            ".claude.tool.tool",
            "SKILL",
            "SKILL#Demo",
            "SKILL#Demo#Usage",
            "app.app"
        ]
    );

    write_file(
        repo,
        ".claude/tool.py",
        "def tool():\n    pass\n\ndef added():\n    pass\n",
    );
    assert!(orbit_index(repo, data.path()));
    assert_eq!(graph_tables(data.path()), full_index_tables(repo));

    std::thread::sleep(std::time::Duration::from_millis(1100));
    write_file(
        repo,
        ".claude/tool.py",
        "def tool():\n    pass\n\ndef refreshed():\n    pass\n",
    );
    let refreshed = orbit_cmd()
        .args(["refresh", repo.to_str().unwrap()])
        .env("ORBIT_DATA_DIR", data.path())
        .output()
        .unwrap();
    assert!(
        refreshed.status.success(),
        "{}",
        String::from_utf8_lossy(&refreshed.stderr)
    );
    assert_eq!(graph_tables(data.path()), full_index_tables(repo));
    assert!(names(definitions).contains(&".claude.tool.refreshed".to_string()));
}

#[test]
#[cfg(unix)]
fn a_full_index_skips_tracked_ignored_files_whose_directory_was_replaced() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            (".gitignore", ".claude/\nbuild/\n"),
            ("app.py", "def app():\n    pass\n"),
        ],
    );
    write_file(repo, ".claude/tool.py", "def tool():\n    pass\n");
    write_file(repo, "build/out.py", "def out():\n    pass\n");
    git(repo, &["add", "--force", ".claude/tool.py", "build/out.py"]);
    git(repo, &["commit", "-qm", "track ignored files"]);
    assert!(orbit_index(repo, data.path()));

    std::fs::remove_dir_all(repo.join("build")).unwrap();
    std::fs::write(repo.join("build"), "not a directory\n").unwrap();
    std::fs::remove_dir_all(repo.join(".claude")).unwrap();
    write_file(repo, "shared/tool.py", "def tool():\n    pass\n");
    std::os::unix::fs::symlink("shared", repo.join(".claude")).unwrap();

    assert!(orbit_index(repo, data.path()));
    assert_eq!(graph_tables(data.path()), full_index_tables(repo));
}

#[test]
#[cfg(unix)]
fn a_full_index_skips_replaced_tracked_ignored_directories_git_status_hides() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            (".gitignore", ".claude/\nbuild/\n"),
            ("src/app.py", "def app():\n    pass\n"),
        ],
    );
    write_file(repo, ".claude/tool.py", "def tool():\n    pass\n");
    write_file(repo, "build/out.py", "def out():\n    pass\n");
    git(repo, &["add", "--force", ".claude/tool.py", "build/out.py"]);
    git(repo, &["commit", "-qm", "track ignored files"]);

    git(
        repo,
        &["sparse-checkout", "set", "--cone", "src", ".claude"],
    );
    std::fs::write(repo.join("build"), "not a directory\n").unwrap();
    git(
        repo,
        &["update-index", "--assume-unchanged", ".claude/tool.py"],
    );
    std::fs::remove_dir_all(repo.join(".claude")).unwrap();
    write_file(repo, "shared/tool.py", "def tool():\n    pass\n");
    std::os::unix::fs::symlink("shared", repo.join(".claude")).unwrap();

    assert!(orbit_index(repo, data.path()));
    let files: Vec<_> = rows(&orbit_sql(
        "SELECT path FROM gl_file ORDER BY path",
        data.path(),
    ))
    .iter()
    .map(|row| row["path"].as_str().unwrap().to_string())
    .collect();
    assert_eq!(
        files,
        [
            ".claude",
            ".gitignore",
            "build",
            "shared/tool.py",
            "src/app.py"
        ]
    );
}

#[test]
#[cfg(target_os = "linux")]
fn a_tracked_ignored_file_with_a_non_utf8_name_is_skipped() {
    use std::os::unix::ffi::OsStrExt;
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            (".gitignore", ".claude/\n"),
            ("app.py", "def app():\n    pass\n"),
        ],
    );
    write_file(repo, ".claude/tool.py", "def tool():\n    pass\n");
    let name = std::ffi::OsStr::from_bytes(b"\xff.py");
    std::fs::write(repo.join(".claude").join(name), "def bad():\n    pass\n").unwrap();
    git(repo, &["add", "--force", ".claude"]);
    git(repo, &["commit", "-qm", "track ignored files"]);

    assert!(orbit_index(repo, data.path()));
    let files: Vec<_> = rows(&orbit_sql(
        "SELECT path FROM gl_file ORDER BY path",
        data.path(),
    ))
    .iter()
    .map(|row| row["path"].as_str().unwrap().to_string())
    .collect();
    assert_eq!(files, [".claude/tool.py", ".gitignore", "app.py"]);
}

fn indexed_files(data: &std::path::Path) -> Vec<String> {
    rows(&orbit_sql("SELECT path FROM gl_file ORDER BY path", data))
        .iter()
        .map(|row| row["path"].as_str().unwrap().to_string())
        .collect()
}

#[test]
#[cfg(target_os = "linux")]
fn an_untracked_file_with_a_non_utf8_name_does_not_fail_the_index() {
    use std::os::unix::ffi::OsStrExt;
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, &[("app.py", "def app():\n    pass\n")]);
    let name = std::ffi::OsStr::from_bytes(b"\xff.py");
    std::fs::write(repo.join(name), "def bad():\n    pass\n").unwrap();
    write_file(repo, "new.py", "def new():\n    pass\n");

    assert!(orbit_index(repo, data.path()));
    assert_eq!(indexed_files(data.path()), ["app.py", "new.py"]);
}

#[test]
fn a_skip_worktree_file_stays_out_of_full_and_incremental_indexes() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            ("app.py", "def app():\n    pass\n"),
            ("local.py", "def local():\n    pass\n"),
        ],
    );
    git(repo, &["update-index", "--skip-worktree", "local.py"]);
    write_file(repo, "local.py", "def edited():\n    pass\n");

    assert!(orbit_index(repo, data.path()));
    assert_eq!(indexed_files(data.path()), ["app.py"]);
    assert_eq!(graph_tables(data.path()), full_index_tables(repo));

    std::thread::sleep(std::time::Duration::from_millis(1100));
    write_file(repo, "local.py", "def edited_again():\n    pass\n");
    assert!(orbit_index(repo, data.path()));
    assert_eq!(graph_tables(data.path()), full_index_tables(repo));
}

#[test]
fn index_db_flag_writes_to_custom_path() {
    let tmp = tempfile::TempDir::new().unwrap();
    let db_path = tmp.path().join("custom.duckdb");
    let repo = create_test_repo();

    let workspace_dir = tempfile::TempDir::new().unwrap();
    let index = || {
        orbit_cmd()
            .args([
                "workspace",
                "index",
                repo.path.to_str().unwrap(),
                "--db",
                db_path.to_str().unwrap(),
            ])
            .env("ORBIT_DATA_DIR", workspace_dir.path())
            .output()
            .unwrap()
    };
    let out = index();
    assert!(
        out.status.success(),
        "index --db failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(db_path.exists(), "custom db file should exist");

    let result = orbit_cmd()
        .args([
            "workspace",
            "sql",
            "-F",
            "json",
            "--db",
            db_path.to_str().unwrap(),
            FILES_SIMPLE,
        ])
        .output()
        .unwrap();
    assert!(result.status.success());
    let json: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(rows(&json).len(), 2);

    git(
        &repo.path,
        &["commit", "--allow-empty", "-m", "new revision"],
    );
    let output = index();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("belongs to another checkout revision")
    );
    let client = duckdb_client::DuckDbClient::open(&db_path).unwrap();
    client
        .execute(
            "UPDATE _orbit_meta SET value = 'outdated' WHERE key = 'local_ddl'",
            &[],
        )
        .unwrap();
    drop(client);
    let before = std::fs::read(&db_path).unwrap();
    let output = index();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("belongs to another checkout revision")
    );
    assert_eq!(
        std::fs::read(&db_path).unwrap(),
        before,
        "ownership rejection must preserve an outdated database"
    );
}

#[test]
fn indexes_non_parsable_git_tree_files() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    init_repo_at(
        &repo,
        &[
            ("src/main.py", "def hello(): pass\n"),
            ("README.md", "# Project\n"),
            ("config/app.yml", "enabled: true\n"),
            ("Dockerfile", "FROM scratch\n"),
            (".gitignore", "target/\n"),
            ("assets/logo.png", "fake png bytes\n"),
            ("docs/only/README.md", "# Nested\n"),
            ("docs/deleted.md", "# Deleted\n"),
        ],
    );
    std::fs::remove_file(repo.join("docs/deleted.md")).unwrap();
    std::fs::create_dir_all(repo.join("notes")).unwrap();
    std::fs::write(repo.join("notes/local.md"), "# Local\n").unwrap();
    std::fs::create_dir_all(repo.join("target")).unwrap();
    std::fs::write(repo.join("target/ignored.md"), "# Ignored\n").unwrap();

    assert!(orbit_index(&repo, data_dir.path()));

    let files = orbit_sql(FILES_SIMPLE, data_dir.path());
    let paths: Vec<_> = rows(&files)
        .into_iter()
        .filter_map(|node| node["path"].as_str().map(str::to_string))
        .collect();
    let unique_paths: BTreeSet<_> = paths.iter().cloned().collect();
    assert_eq!(
        paths.len(),
        unique_paths.len(),
        "duplicate File rows: {paths:?}"
    );
    assert_eq!(
        unique_paths,
        BTreeSet::from([
            ".gitignore".to_string(),
            "Dockerfile".to_string(),
            "README.md".to_string(),
            "assets/logo.png".to_string(),
            "config/app.yml".to_string(),
            "docs/only/README.md".to_string(),
            "notes/local.md".to_string(),
            "src/main.py".to_string(),
        ])
    );

    let result = orbit_sql(
        "SELECT count(*) AS c FROM gl_edge e \
         JOIN gl_directory d ON d.id = e.source_id \
         JOIN gl_file f ON f.id = e.target_id \
         WHERE e.relationship_kind = 'CONTAINS' AND d.path = 'config' AND f.path = 'config/app.yml'",
        data_dir.path(),
    );
    assert_eq!(rows(&result)[0]["c"].as_i64(), Some(1));
}

#[test]
fn sequential_read_consistency() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let baseline = sorted_ids(&orbit_sql(FILES_SIMPLE, data_dir.path()));
    for _ in 0..10 {
        assert_eq!(
            baseline,
            sorted_ids(&orbit_sql(FILES_SIMPLE, data_dir.path()))
        );
    }
}

#[test]
fn unindexable_repo_records_error_in_manifest() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = tempfile::TempDir::new().unwrap();
    git(repo.path(), &["init"]);

    let ok = orbit_cmd()
        .args(["workspace", "index", repo.path().to_str().unwrap()])
        .env("ORBIT_DATA_DIR", data_dir.path())
        .output()
        .unwrap()
        .status
        .success();
    assert!(!ok, "indexing a commitless repo should report failure");

    let manifest = orbit_sql(
        "SELECT CAST(status AS VARCHAR) AS status, error_message FROM _orbit_manifest",
        data_dir.path(),
    );
    let rows = rows(&manifest);
    assert_eq!(rows.len(), 1, "expected one error row, got {rows:?}");
    assert_eq!(rows[0]["status"], "error");
    assert!(
        rows[0]["error_message"]
            .as_str()
            .is_some_and(|m| !m.is_empty()),
        "error row must carry a reason: {:?}",
        rows[0]
    );
}

#[test]
fn nested_repos_indexed_separately() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();

    let parent = workspace.path().join("parent");
    init_repo_at(&parent, &[("src/app.py", "def app(): pass\n")]);

    let nested = parent.join("libs/utils");
    init_repo_at(&nested, &[("src/helper.py", "def helper(): pass\n")]);

    let dd = data_dir.path();
    assert!(orbit_index(&parent, dd));
    assert!(orbit_index(&nested, dd));

    let files = orbit_sql(FILES_FULL, dd);

    assert!(
        !rows_where(&files, "name", "app.py").is_empty(),
        "parent repo file missing"
    );
    assert!(
        !rows_where(&files, "name", "helper.py").is_empty(),
        "nested repo file missing"
    );

    let app_id = rows_where(&files, "name", "app.py")[0]["id"]
        .as_i64()
        .unwrap();
    let helper_id = rows_where(&files, "name", "helper.py")[0]["id"]
        .as_i64()
        .unwrap();
    assert_ne!(app_id, helper_id);
}

#[test]
fn nested_repos_have_distinct_projects() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();

    let repo_a = workspace.path().join("repo-a");
    init_repo_at(&repo_a, &[("src/main.py", "def version_a(): pass\n")]);

    let repo_b = workspace.path().join("repo-b");
    init_repo_at(&repo_b, &[("src/main.py", "def version_b(): pass\n")]);

    let dd = data_dir.path();
    assert!(orbit_index(&repo_a, dd));
    assert!(orbit_index(&repo_b, dd));

    let mains = orbit_sql(
        "SELECT id, project_id, path FROM gl_file WHERE name = 'main.py' ORDER BY project_id",
        dd,
    );
    let rows = rows(&mains);
    assert_eq!(rows.len(), 2, "expected main.py from both repos");
    assert_ne!(
        rows[0]["project_id"].as_i64(),
        rows[1]["project_id"].as_i64(),
        "nested repos must have distinct project_ids"
    );
}

#[test]
fn reindex_nested_doesnt_affect_parent() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();

    let parent = workspace.path().join("parent");
    init_repo_at(&parent, &[("src/app.py", "def app(): pass\n")]);

    let nested = parent.join("libs/core");
    init_repo_at(&nested, &[("src/core.py", "def core(): pass\n")]);

    let dd = data_dir.path();
    assert!(orbit_index(&parent, dd));
    assert!(orbit_index(&nested, dd));

    let before = rows_where(&orbit_sql(FILES_SIMPLE, dd), "name", "app.py").len();

    std::fs::write(nested.join("src/extra.py"), "def extra(): pass\n").unwrap();
    git(&nested, &["add", "-A"]);
    git(&nested, &["commit", "-m", "add extra"]);
    assert!(orbit_index(&nested, dd));

    let files = orbit_sql(FILES_SIMPLE, dd);
    let after = rows_where(&files, "name", "app.py").len();

    assert_eq!(before, after, "parent files should not change");
    assert!(
        !rows_where(&files, "name", "extra.py").is_empty(),
        "new nested file missing"
    );
}

#[test]
fn index_skips_nested_repositories_the_parent_ignores() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();

    let parent = workspace.path().join("parent");
    init_repo_at(
        &parent,
        &[
            (".gitignore", "vendor/\n"),
            ("src/app.py", "def app(): pass\n"),
        ],
    );
    init_repo_at(
        &parent.join("vendor/dependency"),
        &[("dep.py", "def dep(): pass\n")],
    );
    init_repo_at(
        &parent.join("libs/utils"),
        &[("helper.py", "def helper(): pass\n")],
    );

    assert!(orbit_index(&parent, data_dir.path()));

    let indexed = indexed_repo_paths(data_dir.path());
    assert!(
        indexed.iter().any(|path| path.ends_with("/parent")),
        "{indexed:?}"
    );
    assert!(
        indexed.iter().any(|path| path.ends_with("/libs/utils")),
        "{indexed:?}"
    );
    assert!(
        !indexed.iter().any(|path| path.contains("/vendor/")),
        "{indexed:?}"
    );
}

#[test]
fn index_defaults_to_the_current_directory() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    init_repo_at(&repo, &[("main.py", "def main(): pass\n")]);

    let indexed = orbit_cmd()
        .args(["workspace", "index"])
        .current_dir(&repo)
        .env("ORBIT_DATA_DIR", data_dir.path())
        .status()
        .unwrap();

    assert!(indexed.success());
    let indexed = indexed_repo_paths(data_dir.path());
    assert!(
        indexed.iter().any(|path| path.ends_with("/repo")),
        "{indexed:?}"
    );
}

#[test]
fn first_grep_on_a_new_machine_indexes_the_repository() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    init_repo_at(&repo, &[("greeter.py", "def greet_visitor(): pass\n")]);

    let out = orbit_cmd()
        .args(["grep", "greet_visitor"])
        .current_dir(&repo)
        .env("ORBIT_DATA_DIR", data_dir.path())
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("greeter.py"), "{stdout}");
}

#[test]
fn a_busy_graph_is_reported_in_one_line() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let manifest = orbit_sql("SELECT database_path FROM _orbit_manifest", data_dir.path());
    let graph = std::path::Path::new(manifest[0]["database_path"].as_str().unwrap());
    let _writer = duckdb_client::DuckDbClient::open(graph).unwrap();
    let (_, stderr, ok) = run_cmd(&["workspace", "sql", "--all", "SELECT 1"], data_dir.path());

    assert!(!ok);
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
    assert!(stderr.starts_with("The local graph is busy:"), "{stderr}");
    assert!(
        stderr.contains(&format!("(PID {})", std::process::id())),
        "{stderr}"
    );
}

#[test]
fn reset_removes_the_graph_and_keeps_settings() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));
    std::fs::write(data_dir.path().join("graph.duckdb"), b"earlier release").unwrap();
    let (_, stderr, ok) = run_cmd(
        &["config", "set", "telemetry.enabled", "false"],
        data_dir.path(),
    );
    assert!(ok, "{stderr}");

    let (_, stderr, ok) = run_cmd(&["workspace", "reset", "--yes"], data_dir.path());

    assert!(ok, "{stderr}");
    for removed in ["local", "var", "graph.duckdb"] {
        assert!(!data_dir.path().join(removed).exists(), "{removed} remains");
    }
    assert!(data_dir.path().join("settings.json").is_file());
    assert!(orbit_index(&repo.path, data_dir.path()));
    assert_eq!(indexed_repo_paths(data_dir.path()).len(), 1);
}

#[test]
fn reset_dry_run_lists_the_graph_and_removes_nothing() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let (_, stderr, ok) = run_cmd(&["workspace", "reset", "--dry-run"], data_dir.path());

    assert!(ok, "{stderr}");
    assert!(stderr.contains("local"), "{stderr}");
    assert_eq!(indexed_repo_paths(data_dir.path()).len(), 1);
}

#[test]
fn reset_waits_for_open_readers_and_gives_up_without_removing() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));
    let manifest = orbit_sql("SELECT database_path FROM _orbit_manifest", data_dir.path());
    let reader = std::fs::File::open(format!(
        "{}.lock",
        manifest[0]["database_path"].as_str().unwrap()
    ))
    .unwrap();
    reader.lock_shared().unwrap();

    let out = orbit_cmd()
        .args(["workspace", "reset", "--yes"])
        .env("ORBIT_DATA_DIR", data_dir.path())
        .env("ORBIT_WAIT_TIMEOUT_MS", "200")
        .output()
        .unwrap();

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(75), "{stderr}");
    assert!(stderr.contains("gave up waiting"), "{stderr}");
    assert_eq!(indexed_repo_paths(data_dir.path()).len(), 1);
}

fn indexed_repo_paths(data_dir: &std::path::Path) -> Vec<String> {
    let (stdout, stderr, ok) = run_cmd(&["workspace", "list", "-F", "json"], data_dir);
    assert!(ok, "orbit workspace list failed: {stderr}");
    let listed: Vec<Value> = serde_json::from_str(&stdout).unwrap();
    listed
        .iter()
        .map(|repo| repo["repo_path"].as_str().unwrap().to_string())
        .collect()
}

fn run_cmd(args: &[&str], data_dir: &std::path::Path) -> (String, String, bool) {
    let out = orbit_cmd()
        .args(args)
        .current_dir(data_dir)
        .env("ORBIT_DATA_DIR", data_dir)
        .output()
        .expect("spawn orbit");
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        out.status.success(),
    )
}

#[test]
fn schema_lists_duckdb_tables_and_columns() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let (stdout, stderr, ok) = run_cmd(&["workspace", "schema"], data_dir.path());
    assert!(ok, "orbit schema failed: {stderr}");

    for want in [
        "gl_directory",
        "gl_file",
        "gl_definition",
        "gl_imported_symbol",
        "gl_edge",
    ] {
        assert!(stdout.contains(want), "missing table {want}: {stdout}");
    }
    for want in ["id", "name", "path", "project_id"] {
        assert!(stdout.contains(want), "missing column {want}: {stdout}");
    }
}

#[test]
fn schema_raw_is_parseable_json() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let (stdout, stderr, ok) = run_cmd(&["workspace", "schema", "--raw"], data_dir.path());
    assert!(ok, "orbit schema --raw failed: {stderr}");

    let v: Value = serde_json::from_str(&stdout).expect("parseable JSON");
    let tables: BTreeSet<&str> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["table_name"].as_str().unwrap())
        .collect();
    assert!(tables.contains("gl_file"));
    assert!(tables.contains("gl_edge"));
}

#[test]
fn schema_errors_when_db_missing() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let (_, stderr, ok) = run_cmd(&["workspace", "schema"], data_dir.path());
    assert!(!ok, "schema should fail without an indexed graph");
    assert!(
        stderr.contains("no local graph found"),
        "expected missing-graph error: {stderr}"
    );
}

#[test]
fn index_errors_when_path_has_no_git_repository() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let not_a_repo = tempfile::TempDir::new().unwrap();
    std::fs::write(
        not_a_repo.path().join("a.go"),
        "package main\nfunc Alpha() {}\n",
    )
    .unwrap();

    let (_, stderr, ok) = run_cmd(
        &["workspace", "index", not_a_repo.path().to_str().unwrap()],
        data_dir.path(),
    );
    assert!(!ok, "index should fail when the path has no git repository");
    assert!(
        stderr.contains("no git repository found"),
        "expected no-repository error: {stderr}"
    );
}

#[test]
fn index_errors_when_repository_has_no_commits() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let empty_repo = tempfile::TempDir::new().unwrap();
    git(empty_repo.path(), &["init", "--quiet"]);

    for mode in [None, Some("--async")] {
        let mut args = vec!["workspace", "index"];
        args.extend(mode);
        args.push(empty_repo.path().to_str().unwrap());
        let (_, stderr, ok) = run_cmd(&args, data_dir.path());
        assert!(!ok, "index should fail when the repository has no commits");
        assert!(
            stderr.contains("has no commits yet"),
            "expected no-commits error: {stderr}"
        );
        assert!(
            !stderr.contains("ambiguous argument"),
            "raw git error should not leak: {stderr}"
        );
    }
}

#[test]
fn index_does_not_report_an_unreadable_repository_as_empty() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let broken = tempfile::TempDir::new().unwrap();
    git(broken.path(), &["init", "--quiet"]);
    git(
        broken.path(),
        &[
            "-c",
            "user.email=t@t",
            "-c",
            "user.name=t",
            "commit",
            "--allow-empty",
            "--quiet",
            "-m",
            "x",
        ],
    );
    std::fs::remove_dir_all(broken.path().join(".git").join("objects")).unwrap();

    let (_, stderr, ok) = run_cmd(
        &["workspace", "index", broken.path().to_str().unwrap()],
        data_dir.path(),
    );
    assert!(!ok, "index should fail on a repository git cannot read");
    assert!(
        !stderr.contains("has no commits yet"),
        "an unreadable repository must not be reported as empty: {stderr}"
    );
}

#[test]
fn schema_scoped_excludes_unrequested_tables() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let (stdout, stderr, ok) = run_cmd(&["workspace", "schema", "gl_file"], data_dir.path());
    assert!(ok, "orbit schema gl_file failed: {stderr}");

    assert!(stdout.contains("gl_file"), "expected gl_file in output");
    assert!(
        !stdout.contains("gl_directory"),
        "gl_directory should not be in scoped output"
    );
    assert!(
        !stdout.contains("gl_edge"),
        "gl_edge should not be in scoped output"
    );
}

#[test]
fn schema_scoped_raw_contains_only_requested_table() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let (stdout, stderr, ok) = run_cmd(
        &["workspace", "schema", "--raw", "gl_definition"],
        data_dir.path(),
    );
    assert!(ok, "orbit schema --raw gl_definition failed: {stderr}");

    let v: Value = serde_json::from_str(&stdout).expect("parseable JSON");
    let tables: BTreeSet<&str> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["table_name"].as_str().unwrap())
        .collect();

    assert_eq!(tables.len(), 1, "should contain only gl_definition");
    assert!(tables.contains("gl_definition"));
}

#[test]
fn schema_unknown_table_exits_with_error() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    assert!(orbit_index(&repo.path, data_dir.path()));

    let (_, stderr, ok) = run_cmd(&["workspace", "schema", "gl_typo"], data_dir.path());
    assert!(!ok, "schema should fail for unknown table");
    assert!(
        stderr.contains("no table named 'gl_typo'"),
        "expected unknown-table error: {stderr}"
    );
    assert!(
        stderr.contains("Run `orbit workspace schema` to list tables"),
        "expected suggestion to run orbit workspace schema: {stderr}"
    );
}

#[test]
fn workspace_sql_indexes_the_current_repository_on_first_use() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();

    let out = orbit_cmd()
        .args([
            "workspace",
            "sql",
            "-F",
            "json",
            "SELECT COUNT(*) AS n FROM gl_file",
        ])
        .current_dir(&repo.path)
        .env("ORBIT_DATA_DIR", data_dir.path())
        .output()
        .unwrap();

    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let counts: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(counts, json!([{"n": 2}]));
}

fn hermetic_skills_cmd(cache: &std::path::Path) -> std::process::Command {
    let mut cmd = orbit_cmd();
    for key in [
        "ORBIT_API_BASE_URL",
        "ORBIT_AUTH_HEADER_NAME",
        "ORBIT_AUTH_HEADER_VALUE",
        "GITLAB_TOKEN",
        "GITLAB_URL",
    ] {
        cmd.env_remove(key);
    }
    cmd.env("PATH", "/nonexistent-orbit-test-path")
        .env("XDG_CACHE_HOME", cache);
    cmd
}

#[test]
fn skills_lists_and_serves_local_content_without_remote_environment() {
    let cache = tempfile::TempDir::new().unwrap();
    let listing = hermetic_skills_cmd(cache.path())
        .arg("skills")
        .output()
        .unwrap();
    assert!(listing.status.success());
    assert_eq!(
        String::from_utf8_lossy(&listing.stderr).trim(),
        "warning: no GitLab credential found; using the embedded local skill"
    );
    let listing = String::from_utf8(listing.stdout).unwrap();
    assert!(listing.starts_with("orbit — "));
    assert!(listing.contains("Orbit CLI"));

    let manifest = hermetic_skills_cmd(cache.path())
        .args(["skills", "get", "orbit"])
        .output()
        .unwrap();
    assert!(manifest.status.success());
    let manifest = String::from_utf8(manifest.stdout).unwrap();
    assert!(manifest.contains("name: orbit-cli"));
    assert!(manifest.contains("references/local/cli.md"));
    assert!(
        manifest.contains("`orbit skills get orbit [path]`"),
        "served manifest must tell binary users the version-matched access path"
    );

    for path in ["SKILL.md", "references/local/cli.md"] {
        let out = hermetic_skills_cmd(cache.path())
            .args(["skills", "get", "orbit", path])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "`orbit skills get orbit {path}` failed"
        );
        assert!(
            !out.stdout.is_empty(),
            "`orbit skills get orbit {path}` printed nothing"
        );
    }

    let canonical = hermetic_skills_cmd(cache.path())
        .args(["skills", "get", "orbit", "references/local/cli.md"])
        .output()
        .unwrap();
    let named_alias = hermetic_skills_cmd(cache.path())
        .args(["skills", "orbit", "references/local/cli.md"])
        .output()
        .unwrap();
    let path_alias = hermetic_skills_cmd(cache.path())
        .args(["skills", "references/local/cli.md"])
        .output()
        .unwrap();
    assert!(canonical.status.success());
    assert_eq!(canonical.stdout, named_alias.stdout);
    assert_eq!(canonical.stdout, path_alias.stdout);
    assert!(
        !String::from_utf8(canonical.stdout)
            .unwrap()
            .contains("skills get orbit <path>"),
        "the discovery hint must be manifest-only, not appended to subfiles"
    );

    let singular_alias = hermetic_skills_cmd(cache.path())
        .args(["skill", "SKILL.md"])
        .output()
        .unwrap();
    assert!(singular_alias.status.success());
}

#[test]
fn skills_help_presents_get_as_the_canonical_command() {
    let skills_help = orbit_cmd().args(["skills", "--help"]).output().unwrap();
    assert!(skills_help.status.success());
    let skills_help = String::from_utf8(skills_help.stdout).unwrap();
    assert!(skills_help.contains("get   Print an instance-matched agent skill file."));
    assert!(!skills_help.contains("NAME_OR_PATH"));

    let get_help = orbit_cmd()
        .args(["skills", "get", "--help"])
        .output()
        .unwrap();
    assert!(get_help.status.success());
    let get_help = String::from_utf8(get_help.stdout).unwrap();
    assert!(get_help.contains(
        "Print a file from an agent skill served by the selected instance. The orbit skill is composed with local CLI guidance; other skills are printed as the server returns them."
    ));
    assert!(get_help.contains("Usage: orbit skills get <NAME> [PATH]"));
}

#[test]
fn skills_reject_unknown_names_and_paths() {
    let cache = tempfile::TempDir::new().unwrap();
    let unknown_name = hermetic_skills_cmd(cache.path())
        .args(["skills", "get", "unknown-name"])
        .output()
        .unwrap();
    assert!(!unknown_name.status.success());
    assert!(unknown_name.stdout.is_empty());
    let error = String::from_utf8(unknown_name.stderr).unwrap();
    assert!(error.contains("could not fetch the \"unknown-name\" skill"));
    assert!(error.contains("no GitLab credential found"));
    assert!(!error.contains("embedded local skill"));

    let path_as_name = hermetic_skills_cmd(cache.path())
        .args(["skills", "get", "references/local/cli.md"])
        .output()
        .unwrap();
    assert!(!path_as_name.status.success());
    assert!(path_as_name.stdout.is_empty());
    let error = String::from_utf8(path_as_name.stderr).unwrap();
    assert!(error.contains("invalid skill name \"references/local/cli.md\""));
    assert!(!error.contains("path shorthand"));

    for path in [
        "references/does-not-exist.md",
        "../Cargo.toml",
        "/etc/passwd",
        "references/local/../../../secret",
    ] {
        let out = hermetic_skills_cmd(cache.path())
            .args(["skills", "get", "orbit", path])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "`orbit skills get orbit {path}` must exit non-zero"
        );
        assert!(
            out.stdout.is_empty(),
            "`orbit skills get orbit {path}` leaked stdout"
        );
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(
            err.contains("Available files") && err.contains("SKILL.md"),
            "error must list valid paths, got: {err}"
        );
        assert!(err.contains("skills get <name> [path]"));
    }
}

#[test]
fn grep_lists_matching_lines_with_their_definitions() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();
    let dd = data_dir.path();
    assert!(orbit_index(&repo.path, dd));

    let out = orbit_cmd()
        .args(["grep", "open", "--repo"])
        .arg(&repo.path)
        .env("ORBIT_DATA_DIR", dd)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "grep failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("src/utils.py:4:    return open(path).read()  » read_file\n"),
        "{stdout}"
    );
    let repo_arg = repo.path.to_str().unwrap();
    let fqn = "src.utils.read_file";
    let (by_name, err, ok) = run_cmd(&["context", fqn, "--repo", repo_arg], dd);
    assert!(ok, "{err}");
    assert!(by_name.starts_with(&format!("{fqn}  [")), "{by_name}");
    let (file, err, ok) = run_cmd(&["context", "src/utils.py", "--repo", repo_arg], dd);
    assert!(
        ok && file.starts_with("src/utils.py:1-4\n1|import os\n")
            && file.ends_with("» indexed callers of read_file: run (src/main.py:11)\n"),
        "{err}\n{file}"
    );
    let args = ["context", "src/utils.py", fqn, fqn, "--repo", repo_arg];
    let (context, err, ok) = run_cmd(&args, dd);
    assert!(ok && context.contains(&file), "{err}\n{context}");
    assert_eq!(context.matches("return open(path).read()").count(), 2);
    for (command, query, expected) in [
        (
            "grep",
            "App|read_file|READ_FILE",
            "src/utils.py:3:def read_file(path):\n",
        ),
        (
            "grep",
            "App|missing_symbol",
            "orbit: no matches for missing_symbol\n",
        ),
        ("context", "src/utils.py:3-4", "3|def read_file(path):"),
        (
            "context",
            "src/utils.py:3-4",
            "» indexed callers of read_file: run (src/main.py:11)",
        ),
        (
            "context",
            "src/utils.py:4",
            "4|    return open(path).read()",
        ),
        ("context", "src", "Dir:  src  (2 files,"),
    ] {
        let (out, err, ok) = run_cmd(&[command, query, "--repo", repo_arg], dd);
        assert!(
            ok && (out.contains(expected) || err.contains(expected)),
            "{query}: {err}\n{out}"
        );
    }
    let (out, err, ok) = run_cmd(&["grep", "open", "src/main.py", "--repo", repo_arg], dd);
    assert!(
        !ok && out.is_empty()
            && err.contains(
                "orbit: 0 matching lines in src/main.py; 1 in 1 files of src, most in src/utils.py\n"
            ),
        "{err}\n{out}"
    );
    let (out, err, ok) = run_cmd(
        &["grep", "read_file", "lib/utils.py", "--repo", repo_arg],
        dd,
    );
    assert!(
        ok && err.contains("orbit: lib/utils.py not found; searched src/utils.py\n"),
        "{err}\n{out}"
    );
    for missing in ["src.utils.read", "' OR true --", "../outside.py"] {
        let (out, err, ok) = run_cmd(&["context", fqn, missing, "--repo", repo_arg], dd);
        assert!(
            ok && out.starts_with(&format!("» {missing} does not exist\n"))
                && out.contains(&format!("{fqn}  [Function]")),
            "{out}\n{err}"
        );
    }
    let (out, err, ok) = run_cmd(&["context", fqn, "src/utils.py:40", "--repo", repo_arg], dd);
    assert!(!ok && out.is_empty(), "{out}\n{err}");
    for invalid in ["|", "||", " | "] {
        let (out, err, ok) = run_cmd(&["grep", invalid, "--repo", repo_arg], dd);
        assert!(
            !ok && err.contains("no usable search terms"),
            "{out}\n{err}"
        );
    }
}

#[test]
fn grep_only_suggests_tracked_files_for_a_missing_path() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, &[("src/utils.py", "def read_file():\n    pass\n")]);
    write_file(repo, "extra/utils.py", "def read_file():\n    pass\n");
    let repo_arg = repo.to_str().unwrap();
    let (out, err, ok) = run_cmd(
        &["grep", "read_file", "lib/utils.py", "--repo", repo_arg],
        data.path(),
    );
    assert!(
        ok && err.contains("orbit: lib/utils.py not found; searched src/utils.py\n"),
        "{err}\n{out}"
    );
}

#[test]
fn grep_names_the_owner_and_marks_test_code() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            (
                "server.go",
                concat!(
                    "package main\n",
                    "\n",
                    "type Server struct{}\n",
                    "\n",
                    "func (s *Server) Start() {\n",
                    "\tping()\n",
                    "}\n",
                ),
            ),
            (
                "src/lib.rs",
                concat!(
                    "pub fn serve() {\n",
                    "    ping();\n",
                    "}\n",
                    "\n",
                    "#[cfg(feature = \"testkit\")]\n",
                    "pub fn fake() {\n",
                    "    ping();\n",
                    "}\n",
                    "\n",
                    "#[cfg(test)]\n",
                    "mod tests {\n",
                    "    fn helper() {\n",
                    "        ping();\n",
                    "    }\n",
                    "}\n",
                    "\n",
                    "pub struct Server;\n",
                    "\n",
                    "impl Server {\n",
                    "    pub fn start(&self) {\n",
                    "        ping();\n",
                    "    }\n",
                    "}\n",
                ),
            ),
        ],
    );
    let repo_arg = repo.to_str().unwrap();

    let (out, err, ok) = run_cmd(&["grep", "ping", "--repo", repo_arg], data.path());

    assert!(ok, "{err}\n{out}");
    for expected in [
        "src/lib.rs:2:    ping();  » serve\n",
        "src/lib.rs:7:    ping();  » fake [test]\n",
        "src/lib.rs:13:        ping();  » helper [test]\n",
        "src/lib.rs:21:        ping();  » Server::start\n",
        "server.go:6:\tping()  » Server::Start\n",
    ] {
        assert!(out.contains(expected), "{expected:?} missing from\n{out}");
    }
}

const TWO_EXECUTE_TYPES: &str = concat!(
    "pub struct Database;\n",
    "\n",
    "impl Database {\n",
    "    pub fn execute(&self) {}\n",
    "}\n",
    "\n",
    "pub struct Cache;\n",
    "\n",
    "impl Cache {\n",
    "    pub fn execute(&self) {}\n",
    "}\n",
    "\n",
    "pub fn save(database: &Database) {\n",
    "    database.execute();\n",
    "}\n",
    "\n",
    "pub fn warm(cache: &Cache) {\n",
    "    cache.execute();\n",
    "}\n",
    "\n",
    "pub fn mixed(database: &Database, remote: &external::Remote) {\n",
    "    database.execute();\n",
    "    remote.execute();\n",
    "}\n",
);

#[test]
fn grep_names_the_type_a_searched_call_resolves_to() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, &[("src/lib.rs", TWO_EXECUTE_TYPES)]);
    let repo_arg = repo.to_str().unwrap();

    let (out, err, ok) = run_cmd(&["grep", r"\.execute\(", "--repo", repo_arg], data.path());

    assert!(ok, "{err}\n{out}");
    assert_eq!(
        out,
        concat!(
            "src/lib.rs:14:    database.execute();  » save → Database::execute\n",
            "src/lib.rs:18:    cache.execute();  » warm → Cache::execute\n",
            "src/lib.rs:22:    database.execute();  » mixed\n",
            "src/lib.rs:23:    remote.execute();  » mixed\n",
        )
    );

    let (out, err, ok) = run_cmd(
        &["grep", "Database::execute", "--repo", repo_arg],
        data.path(),
    );

    assert!(ok, "{err}\n{out}");
    assert_eq!(
        out,
        concat!(
            "src/lib.rs:4:    pub fn execute(&self) {}  » Database::execute\n",
            "src/lib.rs:14:    database.execute();  » save → Database::execute\n",
        )
    );

    let (_, err, ok) = run_cmd(&["grep", "fn execute", "--repo", repo_arg], data.path());

    assert!(ok, "{err}");
    assert!(
        err.contains(
            "the graph resolves 2 callers of Database::execute (src/lib.rs:4); calls it could not \
             resolve are not listed: save (src/lib.rs:13), mixed (src/lib.rs:21)"
        ),
        "{err}"
    );
}

#[test]
fn grep_names_each_unresolved_method_once_for_several_types() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, &[("src/lib.rs", TWO_EXECUTE_TYPES)]);

    let (_, err, ok) = run_cmd(
        &[
            "grep",
            "Database::execute|Cache::execute",
            "--repo",
            repo.to_str().unwrap(),
        ],
        data.path(),
    );

    assert!(ok, "{err}");
    assert!(
        err.contains("2 more calls to execute( have no resolved type"),
        "{err}"
    );
}

#[test]
fn grep_searches_a_file_name_as_text_not_as_a_type_and_method() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            ("README.md", "# Demo\n\nSee [guide](docs/guide.md).\n"),
            (
                "src/lib.rs",
                "pub fn run() {\n    open(\"README.md\");\n}\n",
            ),
        ],
    );

    let (out, err, ok) = run_cmd(
        &["grep", "README.md", "--repo", repo.to_str().unwrap()],
        data.path(),
    );

    assert!(ok, "{err}\n{out}");
    assert_eq!(out, "src/lib.rs:2:    open(\"README.md\");  » run\n");
    assert!(!err.contains("have no resolved type"), "{err}");
}

#[test]
fn grep_inverts_a_type_qualified_search_like_rg() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, &[("src/lib.rs", TWO_EXECUTE_TYPES)]);

    let (out, err, ok) = run_cmd(
        &[
            "grep",
            "-v",
            "Database::execute",
            "--repo",
            repo.to_str().unwrap(),
        ],
        data.path(),
    );

    assert!(ok, "{err}\n{out}");
    assert_eq!(
        out.lines().count(),
        TWO_EXECUTE_TYPES.lines().count(),
        "{out}"
    );
}

#[test]
fn grep_refreshes_files_that_only_a_type_qualified_search_finds() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(repo, &[("src/lib.rs", TWO_EXECUTE_TYPES)]);
    let repo_arg = repo.to_str().unwrap();
    let (_, err, ok) = run_cmd(
        &["grep", "Database::execute", "--repo", repo_arg],
        data.path(),
    );
    assert!(ok, "{err}");

    std::fs::write(
        repo.join("src/lib.rs"),
        format!("use std::fmt;\n\n{TWO_EXECUTE_TYPES}"),
    )
    .unwrap();
    let out = orbit_cmd()
        .args(["grep", "Database::execute", "--repo", repo_arg])
        .current_dir(data.path())
        .env("ORBIT_DATA_DIR", data.path())
        .env("ORBIT_REFRESH_WAIT_MS", "15000")
        .output()
        .expect("spawn orbit");
    let (out, err, ok) = (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        out.status.success(),
    );

    assert!(ok, "{err}\n{out}");
    assert_eq!(
        out,
        concat!(
            "src/lib.rs:6:    pub fn execute(&self) {}  » Database::execute\n",
            "src/lib.rs:16:    database.execute();  » save → Database::execute\n",
        )
    );
}

#[test]
fn grep_counts_the_types_that_searched_calls_resolve_to() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    let mut source = String::from(concat!(
        "pub struct Database;\n",
        "impl Database {\n",
        "    pub fn execute(&self) {}\n",
        "}\n",
        "pub struct Cache;\n",
        "impl Cache {\n",
        "    pub fn execute(&self) {}\n",
        "}\n",
    ));
    for index in 0..8 {
        source.push_str(&format!(
            "pub fn save_{index}(database: &Database) {{\n    database.execute();\n}}\n"
        ));
    }
    for index in 0..3 {
        source.push_str(&format!(
            "pub fn warm_{index}(cache: &Cache) {{\n    cache.execute();\n}}\n"
        ));
    }
    init_repo_at(repo, &[("src/lib.rs", source.as_str())]);
    let repo_arg = repo.to_str().unwrap();

    let (out, err, ok) = run_cmd(&["grep", r"\.execute\(", "--repo", repo_arg], data.path());

    assert!(ok, "{err}\n{out}");
    assert!(
        err.contains(
            "11 of 11 matching lines call a resolved type: Database::execute (8), Cache::execute (3)"
        ),
        "{err}"
    );
}

#[test]
fn grep_function_context_prints_the_function_around_each_match() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[(
            "src/lib.rs",
            concat!(
                "pub fn first() {\n",
                "    let value = 1;\n",
                "    ping(value);\n",
                "}\n",
                "\n",
                "pub fn second() {\n",
                "    let other = 2;\n",
                "}\n",
            ),
        )],
    );
    let repo_arg = repo.to_str().unwrap();

    let (out, err, ok) = run_cmd(&["grep", "-W", "ping", "--repo", repo_arg], data.path());

    assert!(ok, "{err}\n{out}");
    assert_eq!(
        out,
        concat!(
            "src/lib.rs-1-pub fn first() {\n",
            "src/lib.rs-2-    let value = 1;\n",
            "src/lib.rs:3:    ping(value);  » first\n",
            "src/lib.rs-4-}\n",
        )
    );
}

#[test]
fn grep_chains_like_rg() {
    use std::io::Write;

    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    let repo = repo_dir.path();
    init_repo_at(
        repo,
        &[
            ("src/a.rs", "fn serve() {\n    Ping::send();\n}\n"),
            ("src/b.rs", "fn idle() {}\n"),
        ],
    );
    let repo_arg = repo.to_str().unwrap();
    let grep = |args: &[&str]| {
        let mut full = vec!["grep"];
        full.extend_from_slice(args);
        full.extend_from_slice(&["--repo", repo_arg]);
        run_cmd(&full, data.path())
    };

    assert_eq!(grep(&["--files", "src"]).0, "src/a.rs\nsrc/b.rs\n");
    assert_eq!(grep(&["-L", "Ping", "src"]).0, "src/b.rs\n");
    assert_eq!(grep(&["-l", "--null", "Ping", "src"]).0, "src/a.rs\0");
    assert_eq!(
        grep(&["-o", "Ping::send", "src"]).0,
        "src/a.rs:2:Ping::send\n"
    );
    assert_eq!(grep(&["-c", "ping", "src"]).0, "src/a.rs:1\n");

    let (_, dashed, _) = grep(&["-e", "-> u8", "src"]);
    assert!(!dashed.contains("unexpected argument"), "{dashed}");

    let (exact, folded, _) = grep(&["ping", "src"]);
    assert_eq!(exact, "src/a.rs:2:    Ping::send();  » serve\n");
    assert!(folded.contains("orbit: 0 exact matches"), "{folded}");

    let elsewhere = tempfile::TempDir::new().unwrap();
    let notes = elsewhere.path().join("notes.txt");
    std::fs::write(&notes, "alpha\nbeta\n").unwrap();
    let notes_arg = notes.to_str().unwrap();
    assert_eq!(
        grep(&["beta", notes_arg]).0,
        format!("{notes_arg}:2:beta\n"),
        "a path outside the repository is searched like rg"
    );

    let mut child = orbit_cmd()
        .args(["grep", "-n", "beta"])
        .current_dir(repo)
        .env("ORBIT_DATA_DIR", data.path())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"alpha\nbeta\n")
        .unwrap();
    let piped = child.wait_with_output().unwrap();
    assert_eq!(String::from_utf8_lossy(&piped.stdout), "2:beta\n");
}

#[test]
fn context_reads_a_file_outside_the_repository() {
    let data = tempfile::TempDir::new().unwrap();
    let repo_dir = tempfile::TempDir::new().unwrap();
    init_repo_at(repo_dir.path(), &[("src/a.rs", "fn serve() {}\n")]);
    let repo_arg = repo_dir.path().to_str().unwrap();

    let elsewhere = tempfile::TempDir::new().unwrap();
    let notes = elsewhere.path().join("notes.txt");
    std::fs::write(&notes, "alpha\nbeta\n").unwrap();
    let notes_arg = notes.to_str().unwrap();

    let (whole, err, ok) = run_cmd(&["context", notes_arg, "--repo", repo_arg], data.path());
    assert!(ok, "{err}");
    assert_eq!(whole, format!("{notes_arg}:1-2\n1|alpha\n2|beta\n"));

    let range = format!("{notes_arg}:2-2");
    let (line, err, ok) = run_cmd(&["context", &range, "--repo", repo_arg], data.path());
    assert!(ok, "{err}");
    assert_eq!(line, format!("{notes_arg}:2-2\n2|beta\n"));
}

#[test]
fn context_relationship_order_is_stable_across_overloads() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    init_repo_at(
        &repo,
        &[
            (
                "src/Target.java",
                "public class Target {\n    public Target() {}\n    public void ping() {}\n}\n",
            ),
            (
                "src/Caller.java",
                concat!(
                    "public class Caller {\n",
                    "    public Caller(Target t) { t.ping(); }\n",
                    "    public Caller(Target t, int n) { t.ping(); }\n",
                    "    public void run(Target t) { t.ping(); }\n",
                    "    public void run(Target t, int n) { t.ping(); }\n",
                    "    public void run(Target t, int n, int m) { t.ping(); }\n",
                    "}\n",
                ),
            ),
        ],
    );
    let dd = data_dir.path();
    assert!(orbit_index(&repo, dd));

    let repo_arg = repo.to_str().unwrap();
    for (fqn, section) in [
        ("Target.ping", "Connections (5 indexed):"),
        ("Target", "Used via members (5 indexed):"),
    ] {
        let args = ["context", fqn, "--repo", repo_arg];
        let (first, stderr, ok) = run_cmd(&args, dd);
        assert!(ok, "context {fqn} failed: {stderr}");
        assert!(
            first.find("public void ping() {}").unwrap() < first.find(section).unwrap(),
            "{first}"
        );
        assert_eq!(first.matches("<-- Caller.Caller ").count(), 2, "{first}");
        assert_eq!(first.matches("<-- Caller.run ").count(), 3, "{first}");
        for _ in 0..10 {
            assert_eq!(first, run_cmd(&args, dd).0, "{fqn} output changed");
        }
    }
    let args = ["context", "Caller.run", "Caller.run", "--repo", repo_arg];
    let (by_name, stderr, ok) = run_cmd(&args, dd);
    assert!(ok, "{stderr}");
    assert_eq!(by_name.matches("|    public void run(").count(), 3);
    let (file, stderr, ok) = run_cmd(&["context", "src/Target.java", "--repo", repo_arg], dd);
    assert!(ok, "{stderr}");
    assert!(
        file.contains("public class Target")
            && file.contains(
                "» indexed callers of ping: Caller (src/Caller.java:2), Caller (:3), run (:4), run (:5), run (:6)"
            ),
        "{file}"
    );
}

#[test]
fn file_context_bounds_connections_and_keeps_full_definition_followups() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    let models = (0..67)
        .map(|i| format!("def entry_{i}():\n    return {i}\n\n"))
        .collect::<String>();
    let callers = (0..25).map(|i| format!(
        "import dependency_{i}\nfrom models import entry_0\ndef caller_{i}():\n    return entry_0()\n\n"
    )).collect::<String>();
    init_repo_at(
        &repo,
        &[
            ("src/models.py", &models),
            ("src/callers.py", &callers),
            ("tests/callers.py", &callers),
        ],
    );
    let dd = data_dir.path();
    assert!(orbit_index(&repo, dd));
    let repo_arg = repo.to_str().unwrap();
    let (out, err, ok) = run_cmd(&["context", "src/models.py", "--repo", repo_arg], dd);
    assert!(
        ok && out.starts_with("src/models.py:1-200\n"),
        "{err}\n{out}"
    );
    assert!(
        out.contains("» src/models.py has 201 lines; `")
            && out.contains(" context src/models.py:201-201` reads the rest\n"),
        "{out}"
    );
    assert!(
        out.contains(
            "» indexed callers of entry_0: caller_0 (src/callers.py:3), caller_1 (:8), caller_2 (:13), caller_3 (:18), caller_4 (:23), +20 more, 25 in tests\n"
        ),
        "{out}"
    );
    let (body, err, ok) = run_cmd(&["context", "src.models.entry_0", "--repo", repo_arg], dd);
    assert!(ok && body.contains("return 0"), "{err}\n{body}");
    assert_eq!(body.matches("[calls]").count(), 50, "{body}");
    assert!(!body.contains("connections omitted"), "{body}");
}

#[test]
fn piped_index_prints_one_json_document_per_repository() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let repo = create_test_repo();

    let out = orbit_cmd()
        .args(["workspace", "index", repo.path.to_str().unwrap()])
        .env("ORBIT_DATA_DIR", data_dir.path())
        .output()
        .unwrap();

    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let documents: Vec<Value> = serde_json::Deserializer::from_slice(&out.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .expect("stdout is a stream of JSON documents");
    assert_eq!(documents.len(), 1);
    let document = &documents[0];
    let repository_name = repo.path.file_name().unwrap().to_str().unwrap();
    assert_eq!(document["repository"], json!(repository_name));
    assert!(document["graph"]["files"].as_u64().unwrap() >= 2);
    assert!(document["graph"]["definitions"].as_u64().unwrap() >= 1);
    assert!(document["processing"].is_object());
}

#[test]
fn context_on_markdown_section_shows_parent_and_child_sections() {
    let data_dir = tempfile::TempDir::new().unwrap();
    let workspace = tempfile::TempDir::new().unwrap();
    let repo = workspace.path().join("repo");
    init_repo_at(
        &repo,
        &[(
            "docs/guide.md",
            "# Guide\n\nIntro.\n\n## Setup\n\nInstall it.\n\n### Windows\n\nUse winget.\n\n### Linux\n\nUse apt.\n\n### macOS\n\nUse brew.\n",
        )],
    );
    let dd = data_dir.path();
    assert!(orbit_index(&repo, dd));
    let repo_arg = repo.to_str().unwrap();

    let (setup, err, ok) = run_cmd(&["context", "guide.Guide.Setup", "--repo", repo_arg], dd);
    assert!(ok, "{err}");
    let outline = setup.split("Connections (").nth(1).unwrap_or_default();
    assert!(
        outline.starts_with("4 indexed):")
            && outline.contains("<-- guide#Guide  [defines]")
            && outline.contains("--> guide#Guide#Setup#Windows  [defines]")
            && !outline.contains("docs/guide.md  [defines]"),
        "{setup}"
    );
    let children: Vec<_> = setup
        .lines()
        .filter(|line| line.starts_with("  --> "))
        .map(|line| line.split_whitespace().nth(1).unwrap())
        .collect();
    assert_eq!(
        children,
        [
            "guide#Guide#Setup#Windows",
            "guide#Guide#Setup#Linux",
            "guide#Guide#Setup#macOS"
        ],
        "{setup}"
    );

    let (leaf, err, ok) = run_cmd(
        &["context", "guide.Guide.Setup.Linux", "--repo", repo_arg],
        dd,
    );
    assert!(ok, "{err}");
    let outline = leaf.split("Connections (").nth(1).unwrap_or_default();
    assert!(
        outline.starts_with("1 indexed):")
            && outline.contains("<-- guide#Guide#Setup  [defines]")
            && !outline.contains("-->"),
        "{leaf}"
    );

    let (top, err, ok) = run_cmd(&["context", "guide.Guide", "--repo", repo_arg], dd);
    assert!(ok, "{err}");
    let outline = top.split("Connections (").nth(1).unwrap_or_default();
    assert!(
        outline.starts_with("2 indexed):")
            && outline.contains("<-- docs/guide.md  [defines]")
            && outline.contains("--> guide#Guide#Setup  [defines]")
            && !outline.contains("Linux"),
        "{top}"
    );
}
