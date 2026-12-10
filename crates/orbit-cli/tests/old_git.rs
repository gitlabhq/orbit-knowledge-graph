#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output};

const OLD_GIT_VERSION: &str = "git version 2.34.1";

fn run_orbit_with_old_git(args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    let bin = home.path().join("shim-bin");
    std::fs::create_dir_all(&bin).unwrap();
    let shim = bin.join("git");
    std::fs::write(&shim, format!("#!/bin/sh\necho '{OLD_GIT_VERSION}'\n")).unwrap();
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );

    Command::new(env!("CARGO_BIN_EXE_orbit"))
        .args(args)
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("PATH", path)
        .env("GIT_CEILING_DIRECTORIES", home.path().parent().unwrap())
        .env("ORBIT_TELEMETRY_ENABLED", "false")
        .output()
        .unwrap()
}

#[test]
fn commands_that_run_git_refuse_a_git_without_safe_bare_repository() {
    for args in [
        &["grep", "main"][..],
        &["workspace", "schema"],
        &["schema", "gl_edge"],
    ] {
        let output = run_orbit_with_old_git(args);
        let printed = String::from_utf8_lossy(&output.stderr);

        assert_eq!(output.status.code(), Some(1), "{args:?}: {printed}");
        assert!(
            printed.contains(&format!(
                "orbit needs git 2.38 or newer, found `{OLD_GIT_VERSION}`"
            )),
            "{args:?}: {printed}"
        );
    }
}

#[test]
fn commands_that_never_run_git_work_with_any_git() {
    for args in [&["version"][..], &["list"], &["workspace", "list"]] {
        let output = run_orbit_with_old_git(args);
        let printed = String::from_utf8_lossy(&output.stderr);

        assert!(output.status.success(), "{args:?}: {printed}");
    }
}
