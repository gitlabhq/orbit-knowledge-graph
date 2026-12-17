use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, LazyLock};

use anyhow::Result;
use cgi_next::frontend::project::ProjectTree;
use cgi_next::language::Language;
use orbit_utils::vfs::{
    Limits, Loading, Options, Source, SourceError, Tag, Vfs,
    sources::{Diff, Directory},
};
use orbit_utils::vfs_policies::CodePolicy;
use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm_next::Fingerprint;

use crate::workspace;

const MAX_FILE_BYTES: u64 = 5_000_000;
const MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

pub(super) type Repository = Arc<Vfs<()>>;

pub(super) fn directory(root: &Path) -> Result<Repository> {
    load(WorkingTree { root })
}

/// The per-path load fails on a parent that is no longer a real directory, and
/// sparse checkout, skip-worktree or assume-unchanged can keep such paths listed.
fn under_real_directories(root: &Path, path: &str) -> bool {
    Path::new(path)
        .ancestors()
        .skip(1)
        .filter(|parent| !parent.as_os_str().is_empty())
        .all(|parent| std::fs::symlink_metadata(root.join(parent)).is_ok_and(|meta| meta.is_dir()))
}

struct WorkingTree<'a> {
    root: &'a Path,
}

impl Source for WorkingTree<'_> {
    fn fill<T: Tag>(self, into: &Loading<T>) -> Result<(), SourceError> {
        let (walk, tracked_ignored) = std::thread::scope(|scope| {
            let ignored = scope.spawn(|| workspace::git_tracked_ignored(self.root));
            let walk = Directory(self.root).fill(into);
            let tracked = ignored
                .join()
                .unwrap_or_else(|_| Err(anyhow::anyhow!("git_tracked_ignored panicked")));
            (walk, tracked)
        });
        walk?;
        let mut tracked_ignored =
            tracked_ignored.map_err(|err| SourceError::Io(std::io::Error::other(err)))?;
        tracked_ignored.retain(|path| under_real_directories(self.root, path));
        Diff {
            root: self.root,
            paths: tracked_ignored,
        }
        .fill(into)
    }
}

/// Prints each file by the blob id git's index holds while the file matches it,
/// and by its bytes only when it is modified or untracked.
pub(super) fn print(
    root: &Path,
    working: &workspace::GitChanges,
) -> Result<impl Fn(&Vfs<()>, &str) -> Fingerprint> {
    let blobs = workspace::git_index_blobs(root)?;
    let dirty: FxHashSet<String> = working.changed.iter().cloned().collect();
    Ok(
        move |repository: &Vfs<()>, path: &str| match blobs.get(path) {
            Some(blob) if !dirty.contains(path) => Fingerprint(*blob),
            _ => cgi_next::frontend::content_print(repository, path),
        },
    )
}

pub(super) fn paths(root: &Path, paths: Vec<String>) -> Result<Repository> {
    load(Diff { root, paths })
}

fn load(source: impl orbit_utils::vfs::Source) -> Result<Repository> {
    Ok(Arc::new(Vfs::load(
        source,
        CodePolicy,
        Limits {
            file_bytes: Some(MAX_FILE_BYTES),
            resident_bytes: Some(MEMORY_BUDGET_BYTES),
            ..Limits::default()
        },
        Options::default(),
    )?))
}

pub(super) fn split(
    repository: &Vfs<()>,
    owner: Option<Language>,
) -> BTreeMap<&'static str, (Language, Vec<String>)> {
    let mut families: BTreeMap<&'static str, (Language, Vec<String>)> = BTreeMap::new();
    let mut unparsed = Vec::new();
    for file in repository.files() {
        let language = file
            .keeps()
            .then(|| Language::from_path(&file.path))
            .flatten();
        match language {
            Some(language) => families
                .entry(language.group())
                .or_insert_with(|| (language.group_members()[0], Vec::new()))
                .1
                .push(file.path.to_string()),
            None => unparsed.push(file.path.to_string()),
        }
    }
    let owner = owner.or_else(|| families.values().next().map(|(family, _)| *family));
    for (family, paths) in families.values_mut() {
        if Some(*family) == owner {
            continue;
        }
        paths.extend(
            unparsed
                .iter()
                .filter(|path| manifest_accepts(*family, path))
                .cloned(),
        );
    }
    if let Some(owner) = owner.filter(|_| !unparsed.is_empty()) {
        families
            .entry(owner.group())
            .or_insert_with(|| (owner, Vec::new()))
            .1
            .append(&mut unparsed);
    }
    families
}

static MANIFEST_PROJECTS: LazyLock<FxHashMap<&'static str, Arc<ProjectTree>>> =
    LazyLock::new(|| {
        let mut map = FxHashMap::default();
        for lang in Language::all() {
            let group = lang.group();
            if map.contains_key(group) {
                continue;
            }
            let mut project = ProjectTree::default();
            let loaded = cgi_next::plan().is_ok_and(|compiled| {
                let set = format!("project.{group}");
                project.load(&|name| compiled.setting(&set, name)).is_ok()
            });
            if loaded {
                map.insert(group, Arc::new(project));
            }
        }
        map
    });

fn manifest_accepts(family: Language, path: &str) -> bool {
    MANIFEST_PROJECTS
        .get(family.group())
        .is_some_and(|project| project.accepts(path))
}

pub(super) fn readers(path: &str, owner: Option<Language>, families: &[Language]) -> Vec<Language> {
    if let Some(language) = Language::from_path(path) {
        return vec![language.group_members()[0]];
    }
    families
        .iter()
        .copied()
        .filter(|family| Some(*family) == owner || manifest_accepts(*family, path))
        .collect()
}

pub(super) fn split_removed(
    paths: Vec<String>,
    owner: Option<Language>,
    families: &[Language],
) -> BTreeMap<&'static str, Vec<String>> {
    let non_owners: Vec<Language> = families
        .iter()
        .copied()
        .filter(|family| Some(*family) != owner)
        .collect();
    let mut removed: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
    for path in paths {
        if let Some(language) = Language::from_path(&path) {
            removed.entry(language.group()).or_default().push(path);
            continue;
        }
        for family in &non_owners {
            if manifest_accepts(*family, &path) {
                removed
                    .entry(family.group())
                    .or_default()
                    .push(path.clone());
            }
        }
        if let Some(owner) = owner {
            removed.entry(owner.group()).or_default().push(path);
        }
    }
    removed
}
