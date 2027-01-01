use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use code_graph_incremental::Fingerprint;
use orbit_utils::vfs::{Decision, File, Limits, Options, Pass, Vfs, sources::Diff};
use orbit_utils::vfs_policies::CodePolicy;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::workspace;

const MAX_FILE_BYTES: u64 = 5_000_000;
const MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

pub(super) type Repository = Arc<Vfs<()>>;

pub(super) fn directory(root: &Path) -> Result<Repository> {
    let mut paths = workspace::git_index_files(root)?;
    let mut dirs = FxHashMap::default();
    paths.retain(|path| {
        Path::new(path)
            .parent()
            .is_none_or(|dir| is_real_dir(root, dir, &mut dirs))
    });
    load(Diff { root, paths })
}

fn is_real_dir(root: &Path, dir: &Path, cache: &mut FxHashMap<PathBuf, bool>) -> bool {
    if dir.as_os_str().is_empty() {
        return true;
    }
    if let Some(&ok) = cache.get(dir) {
        return ok;
    }
    let ok = dir
        .parent()
        .is_none_or(|parent| is_real_dir(root, parent, cache))
        && std::fs::symlink_metadata(root.join(dir)).is_ok_and(|meta| meta.is_dir());
    cache.insert(dir.to_path_buf(), ok);
    ok
}

pub(super) fn print(
    root: &Path,
    working: &workspace::GitChanges,
) -> Result<impl Fn(&Vfs<()>, &str) -> Fingerprint> {
    let blobs = workspace::git_index_blobs(root)?;
    let dirty: FxHashSet<String> = working.changed.iter().cloned().collect();
    Ok(
        move |repository: &Vfs<()>, path: &str| match blobs.get(path) {
            Some(blob) if !dirty.contains(path) => Fingerprint(*blob),
            _ => code_graph_incremental::sync::content_print(repository, path),
        },
    )
}

pub(super) fn paths(root: &Path, paths: Vec<String>) -> Result<Repository> {
    load(Diff { root, paths })
}

struct LazyCode;

impl Pass for LazyCode {
    type Tag = ();

    fn metadata(&self, file: &File<'_, ()>) -> Decision<()> {
        match CodePolicy.metadata(file) {
            Decision::Pending => Decision::KeepLazy(()),
            other => other,
        }
    }

    fn content(&self, file: &File<'_, ()>) -> Decision<()> {
        CodePolicy.content(file)
    }
}

fn load(source: impl orbit_utils::vfs::Source) -> Result<Repository> {
    Ok(Arc::new(Vfs::load(
        source,
        LazyCode,
        Limits {
            file_bytes: Some(MAX_FILE_BYTES),
            resident_bytes: Some(MEMORY_BUDGET_BYTES),
            ..Limits::default()
        },
        Options::default(),
    )?))
}
