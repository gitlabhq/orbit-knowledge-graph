use std::path::PathBuf;

use anyhow::Result;
use duckdb_client::DuckDbClient;

use crate::workspace;

pub(super) struct LocalBackend {
    client: crate::database::GraphReader,
    git: workspace::GitInfo,
}

impl LocalBackend {
    pub(super) fn open(
        git: workspace::GitInfo,
        db: Option<PathBuf>,
        no_index: bool,
    ) -> Result<Self> {
        let workspace::IndexedRepo { git, client } = match no_index {
            true => workspace::open_indexed_without_indexing_for(git, db)?,
            false => workspace::open_indexed_for(git, db)?,
        };
        Ok(Self { client, git })
    }

    pub(super) fn git(&self) -> &workspace::GitInfo {
        &self.git
    }

    pub(super) fn client(&self) -> &DuckDbClient {
        &self.client
    }
}
