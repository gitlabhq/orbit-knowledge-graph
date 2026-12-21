use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use orbit_utils::vfs::{
    Limits, Loading, Options, Source, SourceError, Tag, Vfs,
    sources::{Diff, Directory},
};
use orbit_utils::vfs_policies::CodePolicy;
use rustc_hash::FxHashSet;
use tree_vm_next::Fingerprint;

use crate::workspace;

const MAX_FILE_BYTES: u64 = 5_000_000;
const MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

pub(super) type Repository = Arc<Vfs<()>>;

pub(super) fn directory(root: &Path) -> Result<Repository> {
    load(WorkingTree { root })
}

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

pub(super) fn print(
    root: &Path,
    working: &workspace::GitChanges,
) -> Result<impl Fn(&Vfs<()>, &str) -> Fingerprint> {
    let blobs = workspace::git_index_blobs(root)?;
    let dirty: FxHashSet<String> = working.changed.iter().cloned().collect();
    Ok(
        move |repository: &Vfs<()>, path: &str| match blobs.get(path) {
            Some(blob) if !dirty.contains(path) => Fingerprint(*blob),
            _ => code_graph_incremental::frontend::content_print(repository, path),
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
