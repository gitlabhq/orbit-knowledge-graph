//! The graph a run builds, the manifests the resolver read, and its
//! snapshot: the engine's session in a directory store, the manifests
//! carried as the client's bytes of its index.

use std::io;
use std::path::Path;

use rustc_hash::FxHashSet;

use crate::language::SupportLang;
use rule_engine::Engine;
use rule_engine::dir::{DirStore, Staged};
use rule_engine::session::{Opened, Session};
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
        self.session.save(engine, path, &self.client()?)
    }

    /// Stages the graph beside the snapshot at `path`, as
    /// [`Session::stage`] does.
    pub fn stage(
        &self,
        engine: &Engine,
        path: &Path,
        staged: &Path,
        touched: Option<&FxHashSet<rule_engine::Id<rule_engine::tree::Tree>>>,
    ) -> io::Result<Staged> {
        self.session
            .stage(engine, path, staged, touched, &self.client()?)
    }

    /// The manifests, as the client's bytes of the index.
    fn client(&self) -> io::Result<rkyv::util::AlignedVec> {
        let configs: Vec<(String, String)> = self
            .configs
            .iter()
            .map(|c| (c.path.clone(), c.content.clone()))
            .collect();
        rkyv::to_bytes::<rkyv::rancor::BoxedError>(&configs).map_err(io::Error::other)
    }

    /// The labels of the snapshot at `path`, in tree order, without reading
    /// its blocks.
    pub fn labels(path: &Path) -> io::Result<Vec<String>> {
        let (store, name) = DirStore::at(path);
        Session::labels(&store, &name)
    }

    pub fn load(path: &Path, lang_id: SupportLang) -> io::Result<(Engine, Self)> {
        let (store, name) = DirStore::at(path);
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

fn aligned(bytes: &[u8]) -> rkyv::util::AlignedVec {
    let mut out = rkyv::util::AlignedVec::new();
    out.extend_from_slice(bytes);
    out
}
