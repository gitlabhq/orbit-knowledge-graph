mod rules;
mod store;

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

pub use rules::{Claim, Hold, LeaseRules, Renewal};

pub(crate) use store::{Acquisition, Leases};

use crate::versioned::{Revision, Versioned};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Lease {
    Held(HeldLease),
    Released { fence: Fence },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldLease {
    pub holder: HolderId,
    pub expires_at: SystemTime,
    pub fence: Fence,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HolderId(String);

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Fence(u64);

impl HolderId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Fence {
    pub fn new(value: u64) -> Self {
        Self(value)
    }

    pub fn as_micros(self) -> u64 {
        self.0
    }

    fn next_at(self, local_now: SystemTime) -> Self {
        let micros = local_now
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros();
        let micros = u64::try_from(micros).unwrap_or(u64::MAX);
        Self(micros.max(self.0.saturating_add(1)))
    }
}

impl Versioned<Lease> {
    fn is_held_by(&self, holder: &HolderId, fence: Fence, revision: Revision) -> bool {
        self.revision == revision
            && matches!(
                &self.value,
                Some(Lease::Held(held)) if held.holder == *holder && held.fence == fence
            )
    }
}
