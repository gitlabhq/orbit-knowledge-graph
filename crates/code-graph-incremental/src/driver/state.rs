use std::io;
use std::path::Path;

use rustc_hash::FxHashSet;

use crate::language::SupportLang;
use tree_vm::Engine;
use tree_vm::{DirStore, Snapshot, Staged};
use tree_vm::{Opened, Session};

pub use tree_vm::SNAPSHOT_VERSION;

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
}

impl State {
    pub fn save(&self, engine: &Engine, path: &Path) -> io::Result<()> {
        self.session.save(engine, path, &self.client()?)
    }

    pub fn stage(
        &self,
        engine: &Engine,
        path: &Path,
        staged: &Path,
        touched: Option<&FxHashSet<String>>,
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

    pub fn load(
        path: &Path,
        lang_id: SupportLang,
        config: tree_vm::Config,
    ) -> io::Result<(Engine, Self)> {
        let (store, name) = DirStore::at(path);
        let mut opened = Opened::open(&store, &name)?;
        let configs: Vec<(String, String)> =
            rkyv::from_bytes::<_, rkyv::rancor::BoxedError>(&aligned(&opened.client))
                .map_err(io::Error::other)?;
        let engine = crate::CodeGraph::engine(lang_id.group())
            .config(config)
            .snapshot(&mut opened)
            .build()
            .map_err(io::Error::other)?;
        let state = State {
            session: opened.read(&store, &engine)?,
            configs: configs.into_iter().map(Into::into).collect(),
        };
        Ok((engine, state))
    }
}

fn aligned(bytes: &[u8]) -> rkyv::util::AlignedVec {
    let mut out = rkyv::util::AlignedVec::new();
    out.extend_from_slice(bytes);
    out
}
