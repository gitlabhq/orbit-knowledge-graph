use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use rust_embed::Embed;
use serde::{Deserialize, Serialize};

use crate::schema::{Playbook, PlaybookError};

pub const REPO_PLAYBOOKS_REL: &str = ".orbit/playbooks";

#[derive(Embed)]
#[folder = "$PLAYBOOKS_DIR"]
#[include = "*.yaml"]
struct EmbeddedPlaybooks;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum PlaybookSource {
    Gitlab,
    Team { path: PathBuf },
    User { path: PathBuf },
    File { path: PathBuf },
}

impl PlaybookSource {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Gitlab => "gitlab",
            Self::Team { .. } => "team",
            Self::User { .. } => "user",
            Self::File { .. } => "file",
        }
    }

    pub fn path(&self) -> Option<&Path> {
        match self {
            Self::Gitlab => None,
            Self::Team { path } | Self::User { path } | Self::File { path } => Some(path.as_path()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DiscoveredPlaybook {
    pub playbook: Playbook,
    pub source: PlaybookSource,
}

#[derive(Debug, Clone)]
pub struct DiscoveryError {
    pub path: PathBuf,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct DiscoveryReport {
    pub playbooks: Vec<DiscoveredPlaybook>,
    pub errors: Vec<DiscoveryError>,
}

pub fn load_embedded() -> Result<Vec<Playbook>, PlaybookError> {
    let mut paths: Vec<String> = EmbeddedPlaybooks::iter()
        .filter(|p| p.ends_with(".yaml"))
        .map(|p| p.to_string())
        .collect();
    paths.sort();

    let mut out = Vec::new();
    for path in paths {
        let file = EmbeddedPlaybooks::get(&path).ok_or_else(|| PlaybookError::Read {
            path: path.clone(),
            message: "embedded playbook disappeared".into(),
        })?;
        let text = String::from_utf8(file.data.to_vec()).map_err(|e| PlaybookError::Read {
            path: path.clone(),
            message: e.to_string(),
        })?;
        out.push(Playbook::from_yaml(&path, &text)?);
    }
    Ok(out)
}

pub fn discover_playbooks(
    start_dir: &Path,
    user_dir: Option<&Path>,
) -> Result<Vec<DiscoveredPlaybook>, PlaybookError> {
    let report = discover_playbooks_tolerant(start_dir, user_dir)?;
    if let Some(first) = report.errors.first() {
        return Err(PlaybookError::Read {
            path: first.path.display().to_string(),
            message: first.message.clone(),
        });
    }
    Ok(report.playbooks)
}

pub fn discover_playbooks_tolerant(
    start_dir: &Path,
    user_dir: Option<&Path>,
) -> Result<DiscoveryReport, PlaybookError> {
    let mut catalog: BTreeMap<String, DiscoveredPlaybook> = BTreeMap::new();
    let mut errors = Vec::new();

    for playbook in load_embedded()? {
        catalog.insert(
            playbook.name.clone(),
            DiscoveredPlaybook {
                playbook,
                source: PlaybookSource::Gitlab,
            },
        );
    }

    if let Some(dir) = user_dir
        && dir.is_dir()
    {
        let (loaded, dir_errs) = load_dir_tolerant(dir);
        errors.extend(dir_errs);
        for (path, playbook) in loaded {
            catalog.insert(
                playbook.name.clone(),
                DiscoveredPlaybook {
                    playbook,
                    source: PlaybookSource::User { path },
                },
            );
        }
    }

    if let Some(repo_dir) = find_repo_playbooks_dir(start_dir) {
        let (loaded, dir_errs) = load_dir_tolerant(&repo_dir);
        errors.extend(dir_errs);
        for (path, playbook) in loaded {
            catalog.insert(
                playbook.name.clone(),
                DiscoveredPlaybook {
                    playbook,
                    source: PlaybookSource::Team { path },
                },
            );
        }
    }

    Ok(DiscoveryReport {
        playbooks: catalog.into_values().collect(),
        errors,
    })
}

pub fn resolve_playbook(
    name_or_path: &str,
    repo_dir: &Path,
    user_dir: Option<&Path>,
) -> Result<DiscoveredPlaybook, PlaybookError> {
    resolve_playbook_with_cwd(name_or_path, repo_dir, repo_dir, user_dir)
}

pub fn resolve_playbook_with_cwd(
    name_or_path: &str,
    cwd: &Path,
    repo_dir: &Path,
    user_dir: Option<&Path>,
) -> Result<DiscoveredPlaybook, PlaybookError> {
    let candidate = Path::new(name_or_path);
    let looks_like_path = name_or_path.contains(std::path::MAIN_SEPARATOR)
        || name_or_path.contains('/')
        || name_or_path.ends_with(".yaml")
        || name_or_path.ends_with(".yml");

    if looks_like_path {
        let resolved = if candidate.is_absolute() || cwd == Path::new(".") {
            candidate.to_path_buf()
        } else {
            cwd.join(candidate)
        };
        let playbook = Playbook::from_file(&resolved)?;
        return Ok(DiscoveredPlaybook {
            playbook,
            source: PlaybookSource::File { path: resolved },
        });
    }

    let report = discover_playbooks_tolerant(repo_dir, user_dir)?;
    if let Some(err) = report.errors.iter().find(|e| {
        e.path
            .file_stem()
            .and_then(|s| s.to_str())
            .is_some_and(|stem| stem == name_or_path)
    }) {
        return Err(PlaybookError::Invalid {
            name: name_or_path.to_string(),
            message: format!("{} ({})", err.message, err.path.display()),
        });
    }

    if let Some(found) = report
        .playbooks
        .into_iter()
        .find(|entry| entry.playbook.name == name_or_path)
    {
        return Ok(found);
    }

    Err(PlaybookError::NotFound(name_or_path.to_string()))
}

pub fn find_repo_playbooks_dir(start_dir: &Path) -> Option<PathBuf> {
    let mut current = start_dir.canonicalize().ok()?;
    loop {
        let candidate = current.join(REPO_PLAYBOOKS_REL);
        if candidate.is_dir() {
            return Some(candidate);
        }
        if current.join(".git").exists() {
            return None;
        }
        if !current.pop() {
            return None;
        }
    }
}

pub fn load_dir_tolerant(dir: &Path) -> (Vec<(PathBuf, Playbook)>, Vec<DiscoveryError>) {
    let canonical_root = match dir.canonicalize() {
        Ok(p) => p,
        Err(e) => {
            return (
                Vec::new(),
                vec![DiscoveryError {
                    path: dir.to_path_buf(),
                    message: e.to_string(),
                }],
            );
        }
    };
    let read_dir = match std::fs::read_dir(&canonical_root) {
        Ok(rd) => rd,
        Err(e) => {
            return (
                Vec::new(),
                vec![DiscoveryError {
                    path: canonical_root,
                    message: e.to_string(),
                }],
            );
        }
    };

    let mut paths: Vec<PathBuf> = read_dir
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|e| e == "yaml" || e == "yml"))
        .filter(|p| p.is_file())
        .collect();
    paths.sort();

    let mut out = Vec::new();
    let mut errors = Vec::new();
    let mut seen_names = BTreeSet::new();

    for path in paths {
        let canonical = match path.canonicalize() {
            Ok(c) => c,
            Err(e) => {
                errors.push(DiscoveryError {
                    path,
                    message: e.to_string(),
                });
                continue;
            }
        };
        if !canonical.starts_with(&canonical_root) {
            errors.push(DiscoveryError {
                path,
                message: "playbook symlink escapes playbooks directory".into(),
            });
            continue;
        }
        match Playbook::from_file(&canonical) {
            Ok(playbook) => {
                if !seen_names.insert(playbook.name.clone()) {
                    errors.push(DiscoveryError {
                        path: canonical,
                        message: format!(
                            "duplicate playbook `{}` in {}",
                            playbook.name,
                            canonical_root.display()
                        ),
                    });
                    continue;
                }
                out.push((canonical, playbook));
            }
            Err(err) => {
                errors.push(DiscoveryError {
                    path: canonical,
                    message: err.to_string(),
                });
            }
        }
    }
    (out, errors)
}
