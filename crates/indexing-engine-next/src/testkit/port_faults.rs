use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;

use crate::api::lane::LaneId;
use crate::api::payload::{Key, Tenant};
use crate::api::reconciler::JobSummary;
use crate::ports::Backend;
use crate::ports::ledger::{Ledger, LedgerEntry};
use crate::ports::queue::{Delivery, TaskMessage, TaskQueue};
use crate::ports::store::{DeleteOutcome, KeyValueStore, Revision, Versioned, WriteOutcome};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type ReadHook = dyn Fn(String, Arc<dyn KeyValueStore>) -> BoxFuture<anyhow::Result<Versioned<Vec<u8>>>>
    + Send
    + Sync;
type WriteHook = dyn Fn(String, Revision, Vec<u8>, Arc<dyn KeyValueStore>) -> BoxFuture<anyhow::Result<WriteOutcome>>
    + Send
    + Sync;
type DeleteHook = dyn Fn(String, Revision, Arc<dyn KeyValueStore>) -> BoxFuture<anyhow::Result<DeleteOutcome>>
    + Send
    + Sync;

pub struct InterceptStore {
    inner: Arc<dyn KeyValueStore>,
    on_read: Option<Box<ReadHook>>,
    on_write: Option<Box<WriteHook>>,
    on_delete: Option<Box<DeleteHook>>,
}

impl InterceptStore {
    pub fn new(inner: Arc<dyn KeyValueStore>) -> Self {
        Self {
            inner,
            on_read: None,
            on_write: None,
            on_delete: None,
        }
    }

    pub fn on_read<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(String, Arc<dyn KeyValueStore>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Versioned<Vec<u8>>>> + Send + 'static,
    {
        self.on_read = Some(Box::new(move |key, inner| Box::pin(hook(key, inner))));
        self
    }

    pub fn on_write<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(String, Revision, Vec<u8>, Arc<dyn KeyValueStore>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<WriteOutcome>> + Send + 'static,
    {
        self.on_write = Some(Box::new(move |key, expected, value, inner| {
            Box::pin(hook(key, expected, value, inner))
        }));
        self
    }

    pub fn on_delete<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(String, Revision, Arc<dyn KeyValueStore>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<DeleteOutcome>> + Send + 'static,
    {
        self.on_delete = Some(Box::new(move |key, expected, inner| {
            Box::pin(hook(key, expected, inner))
        }));
        self
    }
}

#[async_trait]
impl KeyValueStore for InterceptStore {
    async fn read(&self, key: &str) -> anyhow::Result<Versioned<Vec<u8>>> {
        if let Some(hook) = &self.on_read {
            return hook(key.to_owned(), Arc::clone(&self.inner)).await;
        }
        self.inner.read(key).await
    }

    async fn write(
        &self,
        key: &str,
        expected: Revision,
        value: &[u8],
    ) -> anyhow::Result<WriteOutcome> {
        if let Some(hook) = &self.on_write {
            return hook(
                key.to_owned(),
                expected,
                value.to_vec(),
                Arc::clone(&self.inner),
            )
            .await;
        }
        self.inner.write(key, expected, value).await
    }

    async fn delete(&self, key: &str, expected: Revision) -> anyhow::Result<DeleteOutcome> {
        if let Some(hook) = &self.on_delete {
            return hook(key.to_owned(), expected, Arc::clone(&self.inner)).await;
        }
        self.inner.delete(key, expected).await
    }
}

type PublishHook =
    dyn Fn(TaskMessage, Arc<dyn TaskQueue>) -> BoxFuture<anyhow::Result<()>> + Send + Sync;
type PullHook = dyn Fn(LaneId, usize, Arc<dyn TaskQueue>) -> BoxFuture<anyhow::Result<Vec<Delivery>>>
    + Send
    + Sync;
type ClosedHook = dyn Fn() -> BoxFuture<anyhow::Error> + Send + Sync;

pub struct InterceptQueue {
    inner: Arc<dyn TaskQueue>,
    on_publish: Option<Box<PublishHook>>,
    on_pull: Option<Box<PullHook>>,
    on_closed: Option<Box<ClosedHook>>,
}

impl InterceptQueue {
    pub fn new(inner: Arc<dyn TaskQueue>) -> Self {
        Self {
            inner,
            on_publish: None,
            on_pull: None,
            on_closed: None,
        }
    }

    pub fn on_publish<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(TaskMessage, Arc<dyn TaskQueue>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.on_publish = Some(Box::new(move |message, inner| {
            Box::pin(hook(message, inner))
        }));
        self
    }

    pub fn on_pull<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(LaneId, usize, Arc<dyn TaskQueue>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Vec<Delivery>>> + Send + 'static,
    {
        self.on_pull = Some(Box::new(move |lane, max, inner| {
            Box::pin(hook(lane, max, inner))
        }));
        self
    }

    pub fn on_closed<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Error> + Send + 'static,
    {
        self.on_closed = Some(Box::new(move || Box::pin(hook())));
        self
    }
}

#[async_trait]
impl TaskQueue for InterceptQueue {
    async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
        if let Some(hook) = &self.on_publish {
            return hook(message, Arc::clone(&self.inner)).await;
        }
        self.inner.publish(message).await
    }

    async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
        if let Some(hook) = &self.on_pull {
            return hook(lane.clone(), max, Arc::clone(&self.inner)).await;
        }
        self.inner.pull(lane, max).await
    }

    async fn wait_for_ready(&self, lane: &LaneId) {
        self.inner.wait_for_ready(lane).await;
    }

    async fn wait_until_closed(&self) -> anyhow::Error {
        if let Some(hook) = &self.on_closed {
            return hook().await;
        }
        self.inner.wait_until_closed().await
    }
}

type RecordHook =
    dyn Fn(LedgerEntry, Arc<dyn Ledger>) -> BoxFuture<anyhow::Result<()>> + Send + Sync;

pub struct InterceptLedger {
    inner: Arc<dyn Ledger>,
    on_record: Box<RecordHook>,
}

impl InterceptLedger {
    pub fn on_record<F, Fut>(inner: Arc<dyn Ledger>, hook: F) -> Self
    where
        F: Fn(LedgerEntry, Arc<dyn Ledger>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        Self {
            inner,
            on_record: Box::new(move |entry, inner| Box::pin(hook(entry, inner))),
        }
    }
}

#[async_trait]
impl Ledger for InterceptLedger {
    async fn record(&self, entry: LedgerEntry) -> anyhow::Result<()> {
        (self.on_record)(entry, Arc::clone(&self.inner)).await
    }

    async fn last_job(
        &self,
        tenant: &Tenant,
        worker: &str,
        key: &Key,
    ) -> anyhow::Result<Option<JobSummary>> {
        self.inner.last_job(tenant, worker, key).await
    }
}

pub fn fail_every_nth_progress_read(backend: Backend, every: usize) -> Backend {
    let reads = Arc::new(AtomicUsize::new(0));
    let expiring = InterceptStore::new(Arc::clone(&backend.expiring)).on_read(move |key, inner| {
        let reads = Arc::clone(&reads);
        async move {
            let read = reads.fetch_add(1, Ordering::SeqCst) + 1;
            if read.is_multiple_of(every) {
                return Err(anyhow!("the progress entry does not decode"));
            }
            inner.read(&key).await
        }
    });
    backend.with_expiring(Arc::new(expiring))
}
