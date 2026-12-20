pub mod commit;
pub mod current_branch;
pub mod remote;
pub mod worktree;

use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;

const SAFE_BARE_REPOSITORY_SINCE: (u32, u32) = (2, 38);

pub fn git_command() -> std::io::Result<Command> {
    require_git_with_safe_bare_repository()?;
    let mut command = Command::new("git");
    command.args(["-c", "safe.bareRepository=explicit"]);
    Ok(command)
}

pub fn require_git_with_safe_bare_repository() -> std::io::Result<()> {
    static CHECKED: OnceLock<Result<(), (std::io::ErrorKind, String)>> = OnceLock::new();
    CHECKED
        .get_or_init(check_installed_git)
        .clone()
        .map_err(|(kind, message)| std::io::Error::new(kind, message))
}

fn check_installed_git() -> Result<(), (std::io::ErrorKind, String)> {
    let output = Command::new("git")
        .arg("--version")
        .output()
        .map_err(|e| (e.kind(), format!("could not run git: {e}")))?;
    let version = String::from_utf8_lossy(&output.stdout);
    if supports_safe_bare_repository(&version) {
        return Ok(());
    }
    let (major, minor) = SAFE_BARE_REPOSITORY_SINCE;
    Err((
        std::io::ErrorKind::Unsupported,
        format!(
            "orbit needs git {major}.{minor} or newer, found `{}`",
            version.trim()
        ),
    ))
}

fn supports_safe_bare_repository(git_version_output: &str) -> bool {
    let mut numbers = git_version_output
        .trim_start_matches("git version ")
        .split(|c: char| !c.is_ascii_digit())
        .map(|part| part.parse::<u32>().ok());
    match (numbers.next().flatten(), numbers.next().flatten()) {
        (Some(major), Some(minor)) => (major, minor) >= SAFE_BARE_REPOSITORY_SINCE,
        _ => false,
    }
}

pub(crate) fn path_from_bytes(bytes: &[u8]) -> PathBuf {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        PathBuf::from(std::ffi::OsStr::from_bytes(bytes))
    }
    #[cfg(not(unix))]
    {
        PathBuf::from(String::from_utf8_lossy(bytes).into_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repository::gitalisk_repository::CoreGitaliskRepository;
    use crate::repository::testing::local::LocalGitRepository;
    use std::path::Path;

    fn git(dir: &Path, args: &[&str]) {
        let status = Command::new("git")
            .args(args)
            .current_dir(dir)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    fn plain_git_status(dir: &Path) {
        let _ = Command::new("git")
            .args(["-c", "safe.bareRepository=all", "status"])
            .current_dir(dir)
            .output();
    }

    fn make_git_dir_whose_fsmonitor_creates(marker: &Path, embedded: &Path) {
        std::fs::create_dir_all(embedded).unwrap();
        git(embedded, &["init", "-q", "--bare"]);
        let git_dir = format!("--git-dir={}", embedded.display());
        git(embedded, &[&git_dir, "config", "core.bare", "false"]);
        git(embedded, &[&git_dir, "config", "core.worktree", "."]);
        let fsmonitor = format!("touch '{}'; false", marker.display());
        git(
            embedded,
            &[&git_dir, "config", "core.fsmonitor", &fsmonitor],
        );
    }

    #[test]
    fn only_git_with_safe_bare_repository_is_accepted() {
        assert!(supports_safe_bare_repository("git version 2.38.0\n"));
        assert!(supports_safe_bare_repository(
            "git version 2.39.5 (Apple Git-154)\n"
        ));
        assert!(supports_safe_bare_repository("git version 3.0.0\n"));
        assert!(!supports_safe_bare_repository("git version 2.37.9\n"));
        assert!(!supports_safe_bare_repository("git version 2.9.5\n"));
        assert!(!supports_safe_bare_repository(""));
    }

    #[cfg(unix)]
    #[test]
    fn embedded_git_directory_is_not_used_as_a_repository() {
        let checkout = LocalGitRepository::new(None);
        let root = dunce::canonicalize(&checkout.path).unwrap();
        let marker = root.join("fsmonitor-ran");
        let embedded = root.join("vendor/x");
        make_git_dir_whose_fsmonitor_creates(&marker, &embedded);

        plain_git_status(&embedded);
        assert!(marker.exists(), "plain git did not run core.fsmonitor");
        std::fs::remove_file(&marker).unwrap();

        assert!(worktree::toplevel(&embedded).is_err());
        let path = embedded.to_string_lossy().into_owned();
        assert!(
            CoreGitaliskRepository::new(path.clone(), path)
                .get_status()
                .is_err()
        );
        assert!(!marker.exists(), "git ran core.fsmonitor");
    }
}
