pub use crate::session::{
    Attr, DirStore, Fingerprint, Link, Opened, SNAPSHOT_VERSION, Session, Snapshot, Staged, Store,
    fingerprint,
};
pub use crate::tree::edge::EdgeKind;
pub use crate::tree::value::Loc;
pub use crate::tree::{Node, NodeKey};

use std::io;
use std::path::Path;

use rustc_hash::FxHashSet;

use crate::run::Engine;
use crate::session::dir::Open;

impl Session {
    pub fn save(&self, engine: &Engine, path: &Path, client: &[u8]) -> io::Result<()> {
        self.save_image(&engine.image, path, client)
    }

    pub fn stage(
        &self,
        engine: &Engine,
        snapshot: Snapshot<Open>,
        staged: &Path,
        touched: Option<&FxHashSet<String>>,
        client: &[u8],
    ) -> io::Result<Snapshot<Staged>> {
        self.stage_image(&engine.image, snapshot, staged, touched, client)
    }
}

impl Opened {
    pub fn read(self, store: &dyn Store, engine: &Engine) -> io::Result<Session> {
        self.read_image(store, &engine.image)
    }
}
