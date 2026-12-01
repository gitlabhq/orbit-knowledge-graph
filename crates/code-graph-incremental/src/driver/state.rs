//! The graph a run builds, the manifests the resolver read, and its
//! snapshot: the engine's session in a directory store, the manifests
//! carried as the client's bytes of its index.

use std::io;
use std::path::{Path, PathBuf};

use rustc_hash::FxHashSet;

use crate::language::SupportLang;
use rule_engine::Engine;
use rule_engine::session::{BLOCK, Opened, Session, Store};
use rule_engine::tree::{Part, Tree};

pub use rule_engine::session::SNAPSHOT_VERSION;

pub struct SourceFile {
    pub path: String,
    pub content: String,
}

impl From<(String, String)> for SourceFile {
    fn from((path, content): (String, String)) -> Self {
        Self { path, content }
    }
}

#[derive(Default)]
pub struct State {
    pub session: Session,
    /// Manifest files (`parse_files`) the resolver reads for module roots.
    pub configs: Vec<SourceFile>,
    /// Per tree set, the trees of the last run's whole sets; rebuilt by every
    /// run, so snapshots leave them out.
    pub sets: Vec<Vec<Tree>>,
}

impl State {
    /// Every tree set's trees, in the pipeline's order: the files in the set
    /// they parse into, and the last run's trees in the others.
    pub fn parts(&self, input: usize) -> Vec<Part<'_>> {
        let count = self.sets.len().max(input + 1);
        (0..count)
            .map(|set| match set == input {
                true => Part::from(&self.session.trees[..]),
                false => Part::from(self.sets.get(set).map_or(&[][..], Vec::as_slice)),
            })
            .collect()
    }

    /// Keeps the files whose path `keep` accepts.
    pub(crate) fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        self.session.retain(&keep);
        self.configs.retain(|c| keep(&c.path));
    }

    /// Saves the graph as the index file at `path` plus its blocks in a
    /// directory beside it, and removes the blocks nothing refers to.
    pub fn save(&self, engine: &Engine, path: &Path) -> io::Result<()> {
        let (store, name) = Dir::at(path);
        self.write(engine, &store, &name, &name, None)?;
        Session::sweep(&store, &[&name])
    }

    /// Writes the blocks beside the snapshot at `path` and the index to
    /// `staged`; the snapshot at `path` stays as it was until
    /// [`Staged::commit`] puts the staged one in its place. With `touched`,
    /// the files that changed since the graph was loaded from `path`, a
    /// block with none of them keeps its stored bytes.
    pub fn stage(
        &self,
        engine: &Engine,
        path: &Path,
        staged: &Path,
        touched: Option<&FxHashSet<rule_engine::Id<rule_engine::tree::Tree>>>,
    ) -> io::Result<Staged> {
        let staged = Staged {
            index: staged.to_path_buf(),
            live: path.to_path_buf(),
        };
        let (store, name) = Dir::at(path);
        self.write(engine, &store, &file_name(&staged.index), &name, touched)?;
        Ok(staged)
    }

    fn write(
        &self,
        engine: &Engine,
        store: &Dir,
        name: &str,
        since: &str,
        touched: Option<&FxHashSet<rule_engine::Id<rule_engine::tree::Tree>>>,
    ) -> io::Result<()> {
        let configs: Vec<(String, String)> = self
            .configs
            .iter()
            .map(|c| (c.path.clone(), c.content.clone()))
            .collect();
        let client =
            rkyv::to_bytes::<rkyv::rancor::BoxedError>(&configs).map_err(io::Error::other)?;
        self.session
            .write(engine, store, name, since, touched, &client)
    }

    /// The labels of the snapshot at `path`, in tree order, without reading
    /// its blocks.
    pub fn labels(path: &Path) -> io::Result<Vec<String>> {
        let (store, name) = Dir::at(path);
        Session::labels(&store, &name)
    }

    pub fn load(path: &Path, lang_id: SupportLang) -> io::Result<(Engine, Self)> {
        let (store, name) = Dir::at(path);
        let mut opened = Opened::open(&store, &name)?;
        let configs: Vec<(String, String)> =
            rkyv::from_bytes::<_, rkyv::rancor::BoxedError>(&aligned(&opened.client))
                .map_err(io::Error::other)?;
        let engine = crate::language::engine(lang_id)
            .lang(std::mem::take(&mut opened.lang))
            .build()
            .map_err(io::Error::other)?;
        let state = State {
            session: opened.read(&store, &engine)?,
            configs: configs.into_iter().map(Into::into).collect(),
            sets: Vec::new(),
        };
        Ok((engine, state))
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
        let (store, name) = Dir::at(&self.live);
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
        let (store, name) = Dir::at(&self.live);
        let _ = std::fs::remove_file(&self.index);
        let _ = match store.has(&name) {
            true => Session::sweep(&store, &[&name]),
            false => std::fs::remove_dir_all(&store.blocks),
        };
    }
}

fn aligned(bytes: &[u8]) -> rkyv::util::AlignedVec {
    let mut out = rkyv::util::AlignedVec::new();
    out.extend_from_slice(bytes);
    out
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// A snapshot's directory: indexes as files in it, blocks in a directory
/// named after the live index.
struct Dir {
    dir: PathBuf,
    blocks: PathBuf,
}

impl Dir {
    fn at(path: &Path) -> (Self, String) {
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

impl Store for Dir {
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
