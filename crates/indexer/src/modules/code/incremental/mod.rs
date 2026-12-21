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

#[cfg(test)]
mod policy;
mod run;
pub(super) use run::run;

pub type Repository = Arc<Vfs<()>>;

#[derive(Clone, Debug, Default)]
pub(super) struct EngineLimits;

pub(super) type PhaseStartedCallback = Arc<dyn Fn(&str, &str, usize) + Send + Sync>;

#[expect(dead_code, reason = "fields wired by the follow-up indexer MR")]
pub(super) struct Options {
    pub limits: EngineLimits,
    pub worker_threads: usize,
    pub concurrent_families: usize,
    pub small_family_files: usize,
    pub batch_bytes: usize,
    pub cancelled: Arc<dyn Fn() -> bool + Send + Sync>,
    pub family_finished: Arc<dyn Fn() + Send + Sync>,
    pub phase_started: PhaseStartedCallback,
}

pub(super) fn limits(_config: &CodeIndexingPipelineConfig) -> EngineLimits {
    EngineLimits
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
