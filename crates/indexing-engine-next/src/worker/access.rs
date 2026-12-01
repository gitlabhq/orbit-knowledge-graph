use crate::lease::Fence;
use crate::worker::Worker;

pub struct Exclusive {
    fence: Fence,
}

pub struct Shared;

pub trait Access: sealed::Sealed + Send + Sync + 'static {}

impl Access for Exclusive {}

impl Exclusive {
    pub(crate) fn new(fence: Fence) -> Self {
        Self { fence }
    }

    pub(crate) fn fence(&self) -> Fence {
        self.fence
    }
}

impl Access for Shared {}

pub(crate) use sealed::{Sealed, WorkerVisitor};

mod sealed {
    use super::{Exclusive, Shared, Worker};

    pub trait Sealed: Sized {
        fn visit_worker<W, V>(worker: W, visitor: V) -> V::Output
        where
            W: Worker<Access = Self>,
            V: WorkerVisitor;
    }

    pub trait WorkerVisitor {
        type Output;

        fn visit_exclusive<W: Worker<Access = Exclusive>>(self, worker: W) -> Self::Output;
        fn visit_shared<W: Worker<Access = Shared>>(self, worker: W) -> Self::Output;
    }

    impl Sealed for Exclusive {
        fn visit_worker<W, V>(worker: W, visitor: V) -> V::Output
        where
            W: Worker<Access = Self>,
            V: WorkerVisitor,
        {
            visitor.visit_exclusive(worker)
        }
    }

    impl Sealed for Shared {
        fn visit_worker<W, V>(worker: W, visitor: V) -> V::Output
        where
            W: Worker<Access = Self>,
            V: WorkerVisitor,
        {
            visitor.visit_shared(worker)
        }
    }
}
