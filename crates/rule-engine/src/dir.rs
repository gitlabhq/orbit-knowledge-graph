//! The default store: a snapshot's directory, and the snapshot's stages as
//! a staged index is written beside the live one and swapped in.

use std::io;
use std::path::{Path, PathBuf};

use rustc_hash::FxHashSet;

use crate::session::{BLOCK, Session, Store};
use crate::state::{Stage, State};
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

    /// Writes the blocks beside `snapshot` and the index to `staged`; the
    /// live index stays as it was until [`Snapshot::commit`] puts the staged
    /// one in its place. With `touched`, the trees that changed since the
    /// session was read from the snapshot, a block with none of them keeps
    /// its stored bytes.
    pub fn stage(
        &self,
        engine: &Engine,
        snapshot: Snapshot<Open>,
        staged: &Path,
        touched: Option<&FxHashSet<Id<Tree>>>,
        client: &[u8],
    ) -> io::Result<Snapshot<Staged>> {
        let (store, name) = DirStore::at(&snapshot);
        let live = snapshot.to_path_buf();
        let snapshot = Snapshot(snapshot.0.transition(Staged {
            index: staged.to_path_buf(),
            live,
        }));
        self.write(engine, &store, &file_name(staged), &name, touched, client)?;
        Ok(snapshot)
    }
}

/// The live index file of a snapshot in stage `S`: [`Open`] as found,
/// [`Staged`] with a new index written beside it, [`Committed`] once the new
/// index replaced it. Dropping a staged snapshot discards the new index and
/// the blocks only it refers to.
pub struct Snapshot<S: Stage>(State<PathBuf, S>);

pub struct Open;

pub struct Staged {
    index: PathBuf,
    live: PathBuf,
}

pub struct Committed;

impl Stage for Open {
    type Write = std::convert::Infallible;
    const NAME: &'static str = "open";
}

impl Stage for Staged {
    type Write = std::convert::Infallible;
    const NAME: &'static str = "staged";
}

impl Stage for Committed {
    type Write = std::convert::Infallible;
    const NAME: &'static str = "committed";
}

impl<S: Stage> std::ops::Deref for Snapshot<S> {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Snapshot<Open> {
    pub fn at(path: &Path) -> Self {
        Self(State {
            data: path.to_path_buf(),
            stage: Open,
        })
    }
}

impl Snapshot<Staged> {
    /// The staged index file.
    pub fn staged(&self) -> &Path {
        &self.0.stage.index
    }

    /// Puts the staged index in place and removes the blocks the old one
    /// alone referred to.
    pub fn commit(mut self) -> io::Result<Snapshot<Committed>> {
        let (store, name) = DirStore::at(&self);
        store.rename(&file_name(&self.0.stage.index), &name)?;
        self.0.stage.index = PathBuf::new();
        Session::sweep(&store, &[&name])?;
        Ok(Snapshot(self.0.transition(Committed)))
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
