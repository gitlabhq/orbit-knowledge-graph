use crate::api::Fence;

pub struct Exclusive {
    fence: Fence,
}

pub struct Shared;

pub trait Access: sealed::Sealed + Send + Sync + 'static {}

impl Access for Exclusive {}

impl Exclusive {
    pub(crate) fn fence(&self) -> Fence {
        self.fence
    }
}

impl Access for Shared {}

pub(crate) use sealed::Sealed;

mod sealed {
    use super::{Exclusive, Shared};
    use crate::api::Fence;

    pub trait Sealed: Sized {
        const NEEDS_LEASE: bool;

        fn from_fence(fence: Fence) -> Self;
    }

    impl Sealed for Exclusive {
        const NEEDS_LEASE: bool = true;

        fn from_fence(fence: Fence) -> Self {
            Self { fence }
        }
    }

    impl Sealed for Shared {
        const NEEDS_LEASE: bool = false;

        fn from_fence(_fence: Fence) -> Self {
            Self
        }
    }
}
