use std::io;
use std::path::Path;

use crate::language::SupportLang;
use tree_vm::{DirStore, Engine, Session};

pub fn open(
    path: &Path,
    family: SupportLang,
    config: tree_vm::Config,
) -> io::Result<(Engine, Session)> {
    let store = DirStore::at(path);
    let engine = crate::CodeGraph::engine(family.group())
        .config(config)
        .snapshot(&store)?
        .build()
        .map_err(io::Error::other)?;
    let session = engine.open(&store)?;
    Ok((engine, session))
}

pub fn labels(path: &Path) -> io::Result<Vec<String>> {
    Session::labels(&DirStore::at(path))
}
