use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures::StreamExt;
use orbit_server_config::CodeIndexingPipelineConfig;
use orbit_utils::vfs::{
    LimitKind, Limits, Options as StorageOptions, SourceError, Vfs, sources::Archive,
};
use orbit_utils::vfs_policies::CodePolicy;
use tokio_util::io::{StreamReader, SyncIoBridge};

use super::repository::{ByteStream, CancelOnDrop, cache::RepositoryCacheError};

mod output;
#[cfg(test)]
mod policy;
mod run;
pub(super) use run::run;
#[cfg(test)]
mod tests;

pub type Repository = Arc<Vfs<()>>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct EngineLimits {
    pub max_inputs: usize,
    pub max_tree_depth: usize,
    pub max_set_input_bytes: u64,
    pub max_tree_edges: usize,
    pub budgets: BTreeMap<String, u64>,
}

impl EngineLimits {
    #[cfg(test)]
    pub const UNLIMITED: Self = Self {
        max_inputs: 0,
        max_tree_depth: 0,
        max_set_input_bytes: 0,
        max_tree_edges: 0,
        budgets: BTreeMap::new(),
    };

    pub fn budget(mut self, name: impl Into<String>, ms: u64) -> Self {
        self.budgets.insert(name.into(), ms);
        self
    }

    pub fn file_parse_ms(&self) -> Option<u64> {
        self.budgets.get("file_parse_ms").copied()
    }
}

pub(super) type PhaseStartedCallback = Arc<dyn Fn(&str, &str, usize) + Send + Sync>;

pub(super) struct Options {
    pub limits: EngineLimits,
    pub threads: usize,
    pub batch_bytes: usize,
    pub cancelled: Arc<dyn Fn() -> bool + Send + Sync>,
    pub family_finished: Arc<dyn Fn() + Send + Sync>,
    pub phase_started: PhaseStartedCallback,
}

pub(super) fn limits(config: &CodeIndexingPipelineConfig) -> EngineLimits {
    let base = EngineLimits {
        max_inputs: config.max_files,
        max_tree_depth: config.max_tree_depth,
        max_set_input_bytes: config.max_manifest_bytes,
        max_tree_edges: config.max_file_edges,
        budgets: BTreeMap::new(),
    };
    [
        ("file_parse_ms", config.per_file_parse_timeout_ms),
        ("file_rewrite_ms", config.per_file_walk_timeout_ms),
        ("file_link_ms", config.per_file_ssa_timeout_ms),
        ("file_resolve_ms", config.per_file_timeout_ms),
        (
            "cross_file_resolve_ms",
            config.cross_file_resolve_timeout_ms,
        ),
    ]
    .into_iter()
    .filter(|(_, ms)| *ms != 0)
    .fold(base, |limits, (name, ms)| limits.budget(name, ms))
}

pub(super) async fn load(
    stream: ByteStream,
    config: &CodeIndexingPipelineConfig,
) -> Result<Repository, RepositoryCacheError> {
    fn to_cap<T: Default + PartialOrd>(value: T) -> Option<T> {
        (value > T::default()).then_some(value)
    }
    let limits = Limits {
        file_bytes: to_cap(config.max_file_size_bytes),
        total_bytes: to_cap(config.max_total_bytes),
        files: to_cap(config.max_repository_files),
        resident_bytes: Some(config.source_memory_budget_bytes),
        ..Limits::default()
    };
    let cancel = CancelOnDrop::default();
    let cancelled = cancel.flag();
    let options = StorageOptions {
        compress_spill: config.source_compress_spill,
        cancelled: Some(Box::new(move || cancelled.load(Ordering::Relaxed))),
        ..StorageOptions::default()
    };
    let reader = StreamReader::new(stream.map(|result| result.map_err(std::io::Error::other)));
    let handle = tokio::runtime::Handle::current();
    let span = tracing::Span::current();
    let result = tokio::task::spawn_blocking(move || {
        let _entered = span.enter();
        Vfs::load(
            Archive(SyncIoBridge::new_with_handle(reader, handle)),
            CodePolicy,
            limits,
            options,
        )
    })
    .await
    .map_err(|error| RepositoryCacheError::Archive(error.to_string()))?;
    result.map(Arc::new).map_err(|error| match error {
        SourceError::Empty => RepositoryCacheError::EmptyArchive,
        SourceError::Cap(cap) if matches!(cap.metric, LimitKind::TotalBytes | LimitKind::Files) => {
            RepositoryCacheError::RepositoryTooLarge
        }
        other => RepositoryCacheError::Archive(other.to_string()),
    })
}
