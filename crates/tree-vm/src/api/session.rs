pub use crate::session::{DirStore, Fingerprint, Pending, Session, Snapshot, Store};
pub use crate::tree::Node;

use std::io;

use crate::run::Engine;
use crate::run::builder::EngineBuilder;

impl Engine {
    pub fn open(&self, store: &impl Store) -> io::Result<Session> {
        Session::open(store, &self.image)
    }
}

impl EngineBuilder {
    pub fn snapshot(self, store: &impl Store) -> io::Result<Self> {
        Ok(self.symbols(Session::symbols(store)?))
    }
}
