use std::path::Path;
use std::process::{Command, Output};

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .status()
        .expect("run git");
    assert!(status.success(), "git {args:?} failed");
}

fn indexed_repo(data: &Path) -> tempfile::TempDir {
    let repo = tempfile::tempdir().expect("tempdir");
    std::fs::write(repo.path().join("lib.rs"), "pub fn parse_widget() {}\n").expect("write source");
    git(repo.path(), &["init", "-q"]);
    git(repo.path(), &["add", "-A"]);
    git(repo.path(), &["commit", "-qm", "init"]);
    let indexed = orbit(repo.path(), data, &["index"]);
    assert!(
        indexed.status.success(),
        "{}",
        String::from_utf8_lossy(&indexed.stderr)
    );
    repo
}

fn orbit(repo: &Path, data: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_orbit"))
        .current_dir(repo)
        .args(args)
        .env("ORBIT_DATA_DIR", data)
        .env("NO_COLOR", "1")
        .output()
        .expect("run orbit")
}

#[test]
fn context_names_a_missing_definition_instead_of_a_missing_file() {
    let data = tempfile::tempdir().expect("tempdir");
    let repo = indexed_repo(data.path());

    let output = orbit(
        repo.path(),
        data.path(),
        &["context", "--no-index", "no_such_fn"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains("no indexed definition named `no_such_fn`"),
        "{stderr}"
    );
    assert!(!stderr.contains("No such file or directory"), "{stderr}");

    let output = orbit(
        repo.path(),
        data.path(),
        &["context", "--no-index", "parse_widget", "no_such_fn"],
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(
        stdout.contains("» no indexed definition named `no_such_fn`"),
        "{stdout}"
    );
    assert!(stdout.contains("parse_widget"), "{stdout}");
}

#[test]
fn context_still_reports_a_missing_file_for_a_path() {
    let data = tempfile::tempdir().expect("tempdir");
    let repo = indexed_repo(data.path());

    let output = orbit(
        repo.path(),
        data.path(),
        &["context", "--no-index", "missing.rs"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("missing.rs does not exist"), "{stderr}");
    assert!(!stderr.contains("no indexed definition"), "{stderr}");
}
