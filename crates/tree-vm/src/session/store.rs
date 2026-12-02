use std::io;
use std::path::{Path, PathBuf};

use crate::session::snapshot;

pub trait Store: Sync {
    fn name(&self) -> &str;
    fn get(&self, name: &str) -> io::Result<Vec<u8>>;
    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()>;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn list(&self) -> io::Result<Vec<String>>;
}

pub struct Pending<S: Store> {
    pub(crate) store: S,
    pub(crate) index: Vec<u8>,
}

impl<S: Store> Pending<S> {
    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn commit(mut self) -> io::Result<()> {
        self.store.put(self.store.name(), &self.index)?;
        self.index.clear();
        snapshot::sweep(&self.store)
    }
}

impl<S: Store> Drop for Pending<S> {
    fn drop(&mut self) {
        if !self.index.is_empty() {
            let _ = snapshot::sweep(&self.store);
        }
    }
}

pub struct DirStore {
    path: PathBuf,
    name: String,
}

impl DirStore {
    pub fn at(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            name: path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default(),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn blocks(&self) -> PathBuf {
        self.path.with_extension("blocks")
    }

    fn file(&self, name: &str) -> PathBuf {
        match name.strip_prefix(snapshot::BLOCK) {
            Some(block) => self.blocks().join(format!("{block}.bin")),
            None => self.path.with_file_name(name),
        }
    }
}

impl Store for DirStore {
    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.file(name))
    }

    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let path = self.file(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let temporary = path.with_extension("tmp");
        std::fs::write(&temporary, bytes)?;
        std::fs::rename(&temporary, path)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        std::fs::remove_file(self.file(name))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let Ok(entries) = std::fs::read_dir(self.blocks()) else {
            return Ok(Vec::new());
        };
        let mut names = Vec::new();
        for entry in entries {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if let Some(block) = name.strip_suffix(".bin") {
                names.push(format!("{}{block}", snapshot::BLOCK));
            }
        }
        Ok(names)
    }
}
