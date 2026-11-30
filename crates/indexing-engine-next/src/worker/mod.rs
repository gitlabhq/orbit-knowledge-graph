mod access;
mod error;
mod outcome;
mod pool;

use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;

use crate::payload::{Key, Payload};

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
    access: PhantomData<A>,
}

impl<A: Access> TaskContext<A> {
    pub(crate) fn new(pools: Arc<Pools>) -> Self {
        Self {
            pools,
            access: PhantomData,
        }
    }

    pub fn pool(&self, name: &str) -> PoolRequest<'_> {
        PoolRequest::new(&self.pools, name)
    }
}
