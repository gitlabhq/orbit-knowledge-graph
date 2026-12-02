pub use crate::session::{DirStore, Fingerprint, Pending, Session, Store};
pub use crate::tree::Node;

use std::io;

use crate::run::Engine;
use crate::run::builder::EngineBuilder;
use crate::session::Opened;

impl Session {
    pub fn save<S: Store>(&self, engine: &Engine, store: S) -> io::Result<Pending<S>> {
        Pending::staged(&engine.image, self, store)
    }
}

impl Engine {
    pub fn open(&self, store: &impl Store) -> io::Result<Session> {
        Opened::open(store, store.name())?.read_image(store, &self.image)
    }
}

impl EngineBuilder {
    pub fn snapshot(self, store: &impl Store) -> io::Result<Self> {
        let opened = Opened::open(store, store.name())?;
        Ok(self.symbols(opened.symbols))
    }
}
