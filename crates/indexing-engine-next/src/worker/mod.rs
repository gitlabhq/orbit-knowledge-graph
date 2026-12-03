mod access;
mod error;
mod outcome;
mod pool;

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::OwnedSemaphorePermit;

use crate::lease::Fence;
use crate::payload::{Key, Payload, TaskInput};

pub use access::{Access, Exclusive, Shared};
pub use error::TaskError;
pub use outcome::Outcome;
pub use pool::{Permit, PoolRequest};

pub(crate) use access::{Sealed, WorkerVisitor};
pub(crate) use error::TaskErrorKind;
pub(crate) use outcome::{Completion, EncodedOutcome};
pub(crate) use pool::Pools;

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
    pools: Arc<Pools>,
    access: A,
    slot: Mutex<Option<OwnedSemaphorePermit>>,
}

impl<A: Access> TaskContext<A> {
    pub(crate) fn new(pools: Arc<Pools>, access: A, slot: OwnedSemaphorePermit) -> Self {
        Self {
            pools,
            access,
            slot: Mutex::new(Some(slot)),
        }
    }

    pub fn pool(&self, name: &str) -> PoolRequest<'_> {
        PoolRequest::new(&self.pools, name)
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

pub(crate) fn encode_input<W: Worker>(input: &W::Input) -> Result<TaskInput, serde_json::Error> {
    Ok(TaskInput {
        worker: W::NAME,
        key: W::key(input),
        bytes: serde_json::to_vec(input)?,
    })
}
