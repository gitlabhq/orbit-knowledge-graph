use std::collections::HashMap;
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result};

pub(super) const MAX_SCAN_BYTES: u64 = 2 * 1024 * 1024;

pub(super) const REPO_LOCAL_GIT_ENV: &[&str] = &[
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_NAMESPACE",
    "GIT_PREFIX",
];

pub(super) fn commit_files(repo: &Path, commit: &str) -> Result<HashMap<String, String>> {
    let tree = git(
        repo,
        &["ls-tree", "-r", "-z", "-l", "--end-of-options", commit],
    )?;
    let mut paths: Vec<String> = Vec::new();
    let mut request = String::new();
    for entry in tree.split('\0').filter(|entry| !entry.is_empty()) {
        let Some((meta, path)) = entry.split_once('\t') else {
            continue;
        };
        let mut fields = meta.split_whitespace();
        let (Some(_), Some("blob"), Some(object), Some(size)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if size
            .parse::<u64>()
            .map_or(true, |size| size > MAX_SCAN_BYTES)
        {
            continue;
        }
        paths.push(path.to_string());
        request.push_str(object);
        request.push('\n');
    }
    let mut child = without_repo_git_env(&mut Command::new("git"))
        .args(["cat-file", "--batch"])
        .current_dir(repo)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .context("failed to run git cat-file")?;
    let mut stdin = child.stdin.take().context("git cat-file has no stdin")?;
    let writer = std::thread::spawn(move || {
        use std::io::Write as _;
        stdin.write_all(request.as_bytes())
    });
    let mut output = Vec::new();
    {
        use std::io::Read as _;
        child
            .stdout
            .take()
            .context("git cat-file has no stdout")?
            .read_to_end(&mut output)?;
    }
    writer
        .join()
        .map_err(|_| anyhow::anyhow!("git cat-file writer panicked"))??;
    anyhow::ensure!(child.wait()?.success(), "git cat-file failed");
    let mut files = HashMap::new();
    let mut rest = output.as_slice();
    for path in paths {
        let Some(newline) = rest.iter().position(|&byte| byte == b'\n') else {
            break;
        };
        let header = String::from_utf8_lossy(&rest[..newline]).into_owned();
        rest = &rest[newline + 1..];
        let Some(size) = header
            .split_whitespace()
            .nth(2)
            .and_then(|size| size.parse::<usize>().ok())
        else {
            continue;
        };
        let body = &rest[..size.min(rest.len())];
        rest = &rest[(size + 1).min(rest.len())..];
        if let Ok(text) = std::str::from_utf8(body) {
            files.insert(path, text.to_string());
        }
    }
    Ok(files)
}

pub(super) fn without_repo_git_env(command: &mut Command) -> &mut Command {
    for name in REPO_LOCAL_GIT_ENV {
        command.env_remove(name);
    }
    command
}

pub(super) fn git(repo: &Path, args: &[&str]) -> Result<String> {
    let output = without_repo_git_env(&mut Command::new("git"))
        .args(["-c", "core.hooksPath=/dev/null"])
        .args(args)
        .current_dir(repo)
        .output()
        .with_context(|| format!("failed to run git {}", args.join(" ")))?;
    anyhow::ensure!(
        output.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}
