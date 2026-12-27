use std::io::ErrorKind;
use std::path::Path;

use rayon::prelude::*;

use super::directory::{put_cached, virtual_path};
use super::{Loading, Source, SourceError, Tag};
use crate::safe_fs;

pub struct Diff<'a> {
    pub root: &'a Path,
    pub paths: Vec<String>,
}

fn is_safe_relative_path(path: &Path) -> bool {
    path.components()
        .all(|part| matches!(part, std::path::Component::Normal(_)))
}

impl Source for Diff<'_> {
    fn fill<T: Tag>(self, into: &Loading<T>) -> Result<(), SourceError> {
        let root = dunce::canonicalize(self.root)?;
        self.paths
            .into_par_iter()
            .try_for_each_init(safe_fs::DirCache::default, |cache, path| {
                if !is_safe_relative_path(Path::new(&path)) || path.is_empty() {
                    return Err(
                        std::io::Error::new(ErrorKind::InvalidInput, "invalid diff path").into(),
                    );
                }
                put_cached(
                    cache,
                    root.join(&path),
                    &virtual_path(Path::new(&path))?,
                    into,
                )
            })
    }
}
