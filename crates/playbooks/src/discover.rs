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
            Self::Team { path } | Self::User { path } | Self::File { path } => Some(path),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredPlaybook {
    pub playbook: Playbook,
    pub source: PlaybookSource,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveryReport {
    pub playbooks: Vec<DiscoveredPlaybook>,
    pub errors: Vec<(PathBuf, String)>,
}

pub fn load_embedded() -> Result<Vec<Playbook>, PlaybookError> {
    let mut paths: Vec<String> = EmbeddedPlaybooks::iter()
        .filter(|p| p.ends_with(".yaml"))
        .map(Into::into)
        .collect();
    paths.sort();
    paths
        .into_iter()
        .map(|path| {
            let file = EmbeddedPlaybooks::get(&path)
                .ok_or_else(|| PlaybookError::Invalid(format!("missing embedded {path}")))?;
            let text = String::from_utf8(file.data.to_vec())
                .map_err(|e| PlaybookError::Invalid(format!("{path}: {e}")))?;
            Playbook::from_yaml(&path, &text)
        })
        .collect()
}

pub fn discover_playbooks(
    start_dir: &Path,
    user_dir: Option<&Path>,
) -> Result<DiscoveryReport, PlaybookError> {
    let mut catalog: BTreeMap<String, DiscoveredPlaybook> = load_embedded()?
        .into_iter()
        .map(|pb| {
            (
                pb.name.clone(),
                DiscoveredPlaybook {
                    playbook: pb,
                    source: PlaybookSource::Gitlab,
                },
            )
        })
        .collect();
    let mut errors = Vec::new();
    for (dir, mk) in [
        (
            user_dir.filter(|d| d.is_dir()).map(Path::to_path_buf),
            (|p| PlaybookSource::User { path: p }) as fn(PathBuf) -> PlaybookSource,
        ),
        (find_repo_dir(start_dir), |p| PlaybookSource::Team {
            path: p,
        }),
    ] {
        if let Some(d) = dir {
            let (loaded, errs) = load_dir(&d);
            errors.extend(errs);
            for (path, playbook) in loaded {
                catalog.insert(
                    playbook.name.clone(),
                    DiscoveredPlaybook {
                        playbook,
                        source: mk(path),
                    },
                );
            }
        }
    }
    Ok(DiscoveryReport {
        playbooks: catalog.into_values().collect(),
        errors,
    })
}

pub fn resolve_playbook(
    target: &str,
    cwd: &Path,
    repo_dir: &Path,
    user_dir: Option<&Path>,
) -> Result<DiscoveredPlaybook, PlaybookError> {
    let looks_like_path = target.contains(std::path::MAIN_SEPARATOR)
        || target.contains('/')
        || target.ends_with(".yaml")
        || target.ends_with(".yml");
    if looks_like_path {
        let p = Path::new(target);
        let path = if p.is_absolute() || cwd == Path::new(".") {
            p.to_path_buf()
        } else {
            cwd.join(p)
        };
        return Ok(DiscoveredPlaybook {
            playbook: Playbook::from_file(&path)?,
            source: PlaybookSource::File { path },
        });
    }
    let report = discover_playbooks(repo_dir, user_dir)?;
    if let Some((path, msg)) = report
        .errors
        .iter()
        .find(|(p, _)| p.file_stem().and_then(|s| s.to_str()) == Some(target))
    {
        return Err(PlaybookError::Invalid(format!(
            "{msg} ({})",
            path.display()
        )));
    }
    report
        .playbooks
        .into_iter()
        .find(|e| e.playbook.name == target)
        .ok_or_else(|| PlaybookError::NotFound(target.into()))
}

fn find_repo_dir(start_dir: &Path) -> Option<PathBuf> {
    let mut cur = start_dir.canonicalize().ok()?;
    loop {
        let c = cur.join(REPO_PLAYBOOKS_REL);
        if c.is_dir() {
            return Some(c);
        }
        if cur.join(".git").exists() || !cur.pop() {
            return None;
        }
    }
}

pub type DirLoad = (Vec<(PathBuf, Playbook)>, Vec<(PathBuf, String)>);

pub fn load_dir(dir: &Path) -> DirLoad {
    let root = match dir.canonicalize() {
        Ok(p) => p,
        Err(e) => return (Vec::new(), vec![(dir.to_path_buf(), e.to_string())]),
    };
    let rd = match std::fs::read_dir(&root) {
        Ok(rd) => rd,
        Err(e) => return (Vec::new(), vec![(root, e.to_string())]),
    };
    let mut paths: Vec<PathBuf> = rd
        .filter_map(|e| Some(e.ok()?.path()))
        .filter(|p| p.extension().is_some_and(|e| e == "yaml" || e == "yml") && p.is_file())
        .collect();
    paths.sort();

    let (mut out, mut errs, mut seen) = (Vec::new(), Vec::new(), BTreeSet::new());
    for path in paths {
        let canonical = match path.canonicalize() {
            Ok(c) if c.starts_with(&root) => c,
            Ok(_) => {
                errs.push((path, "symlink escapes playbooks directory".into()));
                continue;
            }
            Err(e) => {
                errs.push((path, e.to_string()));
                continue;
            }
        };
        match Playbook::from_file(&canonical) {
            Ok(pb) if seen.insert(pb.name.clone()) => out.push((canonical, pb)),
            Ok(pb) => errs.push((canonical, format!("duplicate playbook `{}`", pb.name))),
            Err(e) => errs.push((canonical, e.to_string())),
        }
    }
    (out, errs)
}
