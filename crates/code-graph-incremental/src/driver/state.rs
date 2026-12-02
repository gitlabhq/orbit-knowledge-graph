use std::io;
use std::path::Path;

use rustc_hash::FxHashSet;

use crate::language::SupportLang;
use tree_vm::Engine;
use tree_vm::{DirStore, Snapshot, Staged};
use tree_vm::{Opened, Session};

pub use tree_vm::SNAPSHOT_VERSION;

#[derive(Default)]
pub struct State {
    pub session: Session,
}

impl State {
    pub fn save(&self, engine: &Engine, path: &Path) -> io::Result<()> {
        self.session.save(engine, path, &[])
    }

    pub fn stage(
        &self,
        engine: &Engine,
        path: &Path,
        staged: &Path,
        touched: Option<&FxHashSet<String>>,
    ) -> io::Result<Snapshot<Staged>> {
        self.session
            .stage(engine, Snapshot::at(path), staged, touched, &[])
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
        let engine = crate::CodeGraph::engine(lang_id.group())
            .config(config)
            .snapshot(&mut opened)
            .build()
            .map_err(io::Error::other)?;
        let state = State {
            session: opened.read(&store, &engine)?,
        };
        Ok((engine, state))
    }
}
