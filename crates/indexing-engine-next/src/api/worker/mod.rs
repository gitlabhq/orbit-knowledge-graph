mod access;
mod error;
mod outcome;

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::OwnedSemaphorePermit;

use super::Fence;
use super::payload::{Key, Payload, TaskInput};

pub use access::{Access, Exclusive, Shared};
pub use error::TaskError;
pub use outcome::Outcome;

pub(crate) use access::{Sealed, WorkerVisitor};
pub(crate) use error::TaskErrorKind;
pub(crate) use outcome::{Completion, EncodedOutcome};

#[async_trait]
pub trait Worker: Send + Sync + 'static {
    const NAME: &'static str;
    type Access: Access;
    type Input: Payload;
    type Output: Payload;

    fn key(input: &Self::Input) -> Key;
    async fn run(
        &self,
        ctx: &TaskContext<Self::Access>,
        input: Self::Input,
    ) -> Result<Outcome<Self::Output>, TaskError>;
}

pub struct TaskContext<A: Access> {
    pools: Arc<dyn PoolAccess>,
    access: A,
    slot: Mutex<Option<Permit>>,
}

pub struct PoolRequest<'a> {
    pools: &'a dyn PoolAccess,
    name: String,
    key: Option<String>,
}

pub struct Permit {
    _held: Option<OwnedSemaphorePermit>,
    on_release: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(release) = self.on_release.take() {
            release();
        }
    }
}

#[async_trait]
pub(crate) trait PoolAccess: Send + Sync {
    async fn acquire(&self, name: String, key: Option<String>) -> Result<Permit, TaskError>;
}

impl Permit {
    pub(crate) fn with_release(
        held: OwnedSemaphorePermit,
        on_release: impl FnOnce() + Send + Sync + 'static,
    ) -> Self {
        Self {
            _held: Some(held),
            on_release: Some(Box::new(on_release)),
        }
    }

    pub(crate) fn from_release(on_release: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self {
            _held: None,
            on_release: Some(Box::new(on_release)),
        }
    }
}

impl<A: Access> TaskContext<A> {
    pub(crate) fn new(pools: Arc<dyn PoolAccess>, access: A, slot: Permit) -> Self {
        Self {
            pools,
            access,
            slot: Mutex::new(Some(slot)),
        }
    }

    pub fn pool(&self, name: &str) -> PoolRequest<'_> {
        PoolRequest {
            pools: self.pools.as_ref(),
            name: name.to_owned(),
            key: None,
        }
    }

    pub fn detach(&self) {
        self.slot.lock().take();
    }
}

impl TaskContext<Exclusive> {
    pub fn fence(&self) -> Fence {
        self.access.fence()
    }
}

impl PoolRequest<'_> {
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }
}

impl<'a> IntoFuture for PoolRequest<'a> {
    type Output = Result<Permit, TaskError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.pools.acquire(self.name, self.key).await })
    }
}

pub(crate) fn encode_input<W: Worker>(input: &W::Input) -> Result<TaskInput, serde_json::Error> {
    Ok(TaskInput {
        worker: W::NAME,
        key: W::key(input),
        bytes: serde_json::to_vec(input)?,
    })
}
