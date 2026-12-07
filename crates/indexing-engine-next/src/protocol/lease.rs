use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

pub use crate::api::Fence;

use super::versioned::{Revision, Versioned};
use crate::api::TaskId;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseRules {
    pub ttl: Duration,
    pub renew_every: Duration,
    pub skew_margin: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    holder: HolderId,
    task: TaskId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hold {
    holder: HolderId,
    task: TaskId,
    fence: Fence,
    seen: Revision,
    expires_at: SystemTime,
    renew_at: SystemTime,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Renewal {
    Extend(HeldLease),
    Lost,
}

impl HolderId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Claim {
    pub fn new(holder: HolderId, task: TaskId) -> Self {
        Self { holder, task }
    }

    pub fn lease_if_free(
        &self,
        rules: &LeaseRules,
        entry: &Versioned<Lease>,
        local_now: SystemTime,
    ) -> Option<HeldLease> {
        let last_fence = match &entry.value {
            None => Fence::default(),
            Some(Lease::Released { fence }) => *fence,
            Some(Lease::Held(held)) if local_now >= held.expires_at + rules.skew_margin => {
                held.fence
            }
            Some(Lease::Held(_)) => return None,
        };
        let fence = last_fence.next_at(local_now);
        Some(rules.lease_for(&self.holder, fence, local_now))
    }

    pub fn into_hold(
        self,
        rules: &LeaseRules,
        lease: &HeldLease,
        written: Revision,
        local_now: SystemTime,
    ) -> Hold {
        Hold {
            holder: self.holder,
            task: self.task,
            fence: lease.fence,
            seen: written,
            expires_at: lease.expires_at,
            renew_at: local_now + rules.renew_every,
        }
    }
}

impl Hold {
    pub fn is_renew_due(&self, local_now: SystemTime) -> bool {
        local_now >= self.renew_at
    }

    pub fn build_renewal(
        &self,
        rules: &LeaseRules,
        entry: &Versioned<Lease>,
        local_now: SystemTime,
    ) -> Renewal {
        if self.still_holds(entry) {
            Renewal::Extend(rules.lease_for(&self.holder, self.fence, local_now))
        } else {
            Renewal::Lost
        }
    }

    pub fn record_renewal(
        &mut self,
        rules: &LeaseRules,
        lease: &HeldLease,
        written: Revision,
        local_now: SystemTime,
    ) {
        self.seen = written;
        self.expires_at = lease.expires_at;
        self.renew_at = local_now + rules.renew_every;
    }

    pub fn build_release(&self) -> Lease {
        Lease::Released { fence: self.fence }
    }

    pub fn still_holds(&self, entry: &Versioned<Lease>) -> bool {
        entry.is_held_by(&self.holder, self.fence, self.seen)
    }

    pub fn task(&self) -> TaskId {
        self.task
    }

    pub fn fence(&self) -> Fence {
        self.fence
    }

    pub fn seen_revision(&self) -> Revision {
        self.seen
    }

    pub fn expires_at(&self) -> SystemTime {
        self.expires_at
    }

    pub fn renew_at(&self) -> SystemTime {
        self.renew_at
    }
}

impl LeaseRules {
    fn lease_for(&self, holder: &HolderId, fence: Fence, local_now: SystemTime) -> HeldLease {
        HeldLease {
            holder: holder.clone(),
            expires_at: local_now + self.ttl,
            fence,
        }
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
