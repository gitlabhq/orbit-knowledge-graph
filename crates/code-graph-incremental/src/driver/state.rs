use std::io;
use std::path::Path;

use rustc_hash::FxHashSet;

use crate::language::SupportLang;
use rule_engine::Engine;
use rule_engine::dir::{DirStore, Snapshot, Staged};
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
    pub configs: Vec<SourceFile>,
    pub sets: Vec<Vec<Tree>>,
}

impl State {
    pub fn parts(&self, input: usize) -> Vec<Part<'_>> {
        let count = self.sets.len().max(input + 1);
        (0..count)
            .map(|set| match set == input {
                true => Part::from(&self.session.trees[..]),
                false => Part::from(self.sets.get(set).map_or(&[][..], Vec::as_slice)),
            })
            .collect()
    }

    pub fn save(&self, engine: &Engine, path: &Path) -> io::Result<()> {
        self.session.save(engine, path, &self.client()?)
    }

    pub fn stage(
        &self,
        engine: &Engine,
        path: &Path,
        staged: &Path,
        touched: Option<&FxHashSet<rule_engine::Id<rule_engine::tree::Tree>>>,
    ) -> io::Result<Snapshot<Staged>> {
        self.session
            .stage(engine, Snapshot::at(path), staged, touched, &self.client()?)
    }

    fn client(&self) -> io::Result<rkyv::util::AlignedVec> {
        let configs: Vec<(String, String)> = self
            .configs
            .iter()
            .map(|c| (c.path.clone(), c.content.clone()))
            .collect();
        rkyv::to_bytes::<rkyv::rancor::BoxedError>(&configs).map_err(io::Error::other)
    }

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
        let engine = crate::CodeGraph::engine(lang_id.group())
            .symbols(std::mem::take(&mut opened.symbols))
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
