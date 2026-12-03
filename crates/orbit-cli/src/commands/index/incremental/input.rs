use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use code_graph_incremental::frontend::project::ProjectTree;
use code_graph_incremental::language::Language;
use orbit_utils::vfs::{
    Limits, Loading, Options, Source, SourceError, Tag, Vfs,
    sources::{Diff, Directory},
};
use orbit_utils::vfs_policies::CodePolicy;
use tree_vm::Fingerprint;

use crate::workspace;

const MAX_FILE_BYTES: u64 = 5_000_000;
const MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

pub(super) type Repository = Arc<Vfs<()>>;

pub(super) fn directory(root: &Path) -> Result<Repository> {
    let mut tracked_ignored = workspace::git_tracked_ignored(root)?;
    tracked_ignored.retain(|path| under_real_directories(root, path));
    load(WorkingTree {
        root,
        tracked_ignored,
    })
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
    tracked_ignored: Vec<String>,
}

impl Source for WorkingTree<'_> {
    fn fill<T: Tag>(self, into: &Loading<T>) -> Result<(), SourceError> {
        Directory(self.root).fill(into)?;
        Diff {
            root: self.root,
            paths: self.tracked_ignored,
        }
        .fill(into)
    }
}

/// Prints each file by the blob id git's index holds while the file matches it,
/// and by its bytes only when it is modified or untracked.
pub(super) fn print(root: &Path) -> Result<impl Fn(&Vfs<()>, &str) -> Fingerprint> {
    let blobs = workspace::git_index_blobs(root)?;
    let dirty: std::collections::HashSet<String> = workspace::git_working_changes(root)?
        .changed
        .into_iter()
        .collect();
    Ok(
        move |repository: &Vfs<()>, path: &str| match blobs.get(path) {
            Some(blob) if !dirty.contains(path) => Fingerprint(*blob),
            _ => code_graph_incremental::driver::content_print(repository, path),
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
        let reads = manifest_reader(*family);
        paths.extend(unparsed.iter().filter(|path| reads(path)).cloned());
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

/// Whether a family's project frontend reads the file at a path.
fn manifest_reader(family: Language) -> impl Fn(&str) -> bool {
    let mut project = ProjectTree::default();
    let loaded =
        code_graph_incremental::engine(&code_graph_incremental::language::members(family.group()))
            .build()
            .is_ok_and(|engine| {
                let set = format!("project.{}", family.group());
                project.load(&|name| engine.setting(&set, name)).is_ok()
            });
    move |path| loaded && project.accepts(path)
}

pub(super) fn readers(path: &str, owner: Option<Language>, families: &[Language]) -> Vec<Language> {
    if let Some(language) = Language::from_path(path) {
        return vec![language.group_members()[0]];
    }
    families
        .iter()
        .copied()
        .filter(|family| Some(*family) == owner || manifest_reader(*family)(path))
        .collect()
}

pub(super) fn split_removed(
    paths: Vec<String>,
    owner: Option<Language>,
    families: &[Language],
) -> BTreeMap<&'static str, Vec<String>> {
    let readers: Vec<_> = families
        .iter()
        .filter(|family| Some(**family) != owner)
        .map(|family| (family.group(), manifest_reader(*family)))
        .collect();
    let mut removed: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
    for path in paths {
        if let Some(language) = Language::from_path(&path) {
            removed.entry(language.group()).or_default().push(path);
            continue;
        }
        for (family, reads) in &readers {
            if reads(&path) {
                removed.entry(family).or_default().push(path.clone());
            }
        }
        if let Some(owner) = owner {
            removed.entry(owner.group()).or_default().push(path);
        }
    }
    removed
}
