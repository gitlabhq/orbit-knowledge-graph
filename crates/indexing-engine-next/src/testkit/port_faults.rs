use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;

use crate::api::TaskId;
use crate::ports::Backend;
use crate::ports::queue::TaskProgress;
use crate::ports::store::{DeleteOutcome, Revision, Versioned, VersionedStore, WriteOutcome};

struct FailEveryNthRead {
    progress: Arc<dyn VersionedStore<TaskId, TaskProgress>>,
    every: usize,
    reads: AtomicUsize,
}

pub fn fail_every_nth_progress_read(backend: Backend, every: usize) -> Backend {
    let progress = FailEveryNthRead {
        progress: backend.progress.clone(),
        every,
        reads: AtomicUsize::new(0),
    };
    Backend {
        progress: Arc::new(progress),
        ..backend
    }
}

#[async_trait]
impl VersionedStore<TaskId, TaskProgress> for FailEveryNthRead {
    async fn read(&self, task: &TaskId) -> anyhow::Result<Versioned<TaskProgress>> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if read.is_multiple_of(self.every) {
            return Err(anyhow!("the progress entry does not decode"));
        }
        self.progress.read(task).await
    }

    async fn write(
        &self,
        task: &TaskId,
        expected: Revision,
        progress: &TaskProgress,
    ) -> anyhow::Result<WriteOutcome> {
        self.progress.write(task, expected, progress).await
    }

    async fn delete(&self, task: &TaskId, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        self.progress.delete(task, expected).await
    }
}
