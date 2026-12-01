//! The default store: a snapshot's directory, with the store transaction
//! that writes a session beside the live index and swaps it in.

use std::io;
use std::path::{Path, PathBuf};

use rustc_hash::FxHashSet;

use crate::session::{BLOCK, Session, Store};
use crate::tree::Tree;
use crate::{Engine, Id};

/// A snapshot's directory: indexes as files in it, blocks in a directory
/// named after the live index.
pub struct DirStore {
    dir: PathBuf,
    blocks: PathBuf,
}

impl DirStore {
    /// The store of the snapshot at `path`, and the name of its index.
    pub fn at(path: &Path) -> (Self, String) {
        let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
        let store = Self {
            dir,
            blocks: path.with_extension("blocks"),
        };
        (store, file_name(path))
    }

    fn path(&self, name: &str) -> PathBuf {
        match name.strip_prefix(BLOCK) {
            Some(block) => self.blocks.join(format!("{block}.bin")),
            None => self.dir.join(name),
        }
    }
}

impl Store for DirStore {
    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.path(name))
    }

    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let path = self.path(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let temporary = path.with_extension("tmp");
        std::fs::write(&temporary, bytes)?;
        std::fs::rename(&temporary, path)
    }

    fn has(&self, name: &str) -> bool {
        self.path(name).exists()
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        std::fs::remove_file(self.path(name))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        std::fs::rename(self.path(from), self.path(to))
    }

    fn blocks(&self) -> io::Result<Vec<String>> {
        let Ok(entries) = std::fs::read_dir(&self.blocks) else {
            return Ok(Vec::new());
        };
        let mut names = Vec::new();
        for entry in entries {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if let Some(block) = name.strip_suffix(".bin") {
                names.push(format!("{BLOCK}{block}"));
            }
        }
        Ok(names)
    }
}

impl Session {
    /// Saves the session as the index file at `path` plus its blocks in a
    /// directory beside it, and removes the blocks nothing refers to.
    pub fn save(&self, engine: &Engine, path: &Path, client: &[u8]) -> io::Result<()> {
        let (store, name) = DirStore::at(path);
        self.write(engine, &store, &name, &name, None, client)?;
        Session::sweep(&store, &[&name])
    }

    /// Writes the blocks beside the snapshot at `path` and the index to
    /// `staged`; the snapshot at `path` stays as it was until
    /// [`Staged::commit`] puts the staged one in its place. With `touched`,
    /// the trees that changed since the session was read from `path`, a
    /// block with none of them keeps its stored bytes.
    pub fn stage(
        &self,
        engine: &Engine,
        path: &Path,
        staged: &Path,
        touched: Option<&FxHashSet<Id<Tree>>>,
        client: &[u8],
    ) -> io::Result<Staged> {
        let staged = Staged {
            index: staged.to_path_buf(),
            live: path.to_path_buf(),
        };
        let (store, name) = DirStore::at(path);
        self.write(
            engine,
            &store,
            &file_name(&staged.index),
            &name,
            touched,
            client,
        )?;
        Ok(staged)
    }
}

/// A snapshot written beside the live one. [`Staged::commit`] puts it in
/// place; dropping it removes the staged index and the blocks only it
/// refers to.
#[must_use]
pub struct Staged {
    index: PathBuf,
    live: PathBuf,
}

impl Staged {
    /// The staged index file.
    pub fn path(&self) -> &Path {
        &self.index
    }

    /// Puts the staged index in place and removes the blocks the old one
    /// alone referred to.
    pub fn commit(mut self) -> io::Result<()> {
        let (store, name) = DirStore::at(&self.live);
        store.rename(&file_name(&self.index), &name)?;
        self.index = PathBuf::new();
        Session::sweep(&store, &[&name])
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if self.index.as_os_str().is_empty() {
            return;
        }
        let (store, name) = DirStore::at(&self.live);
        let _ = std::fs::remove_file(&self.index);
        let _ = match store.has(&name) {
            true => Session::sweep(&store, &[&name]),
            false => std::fs::remove_dir_all(&store.blocks),
        };
    }
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}
