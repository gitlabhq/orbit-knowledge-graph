pub mod config;
pub mod lane;
pub mod payload;
pub mod planner;
pub mod reconciler;
pub mod trigger;
pub mod worker;

use std::fmt::Display;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TaskId(Uuid);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobId(Uuid);

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Fence(u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: &'static str,
    pub message: String,
}

impl TaskId {
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }

    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl JobId {
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }

    pub fn as_uuid(&self) -> Uuid {
        self.0
    }

    pub(crate) fn open() -> Self {
        Self(Uuid::now_v7())
    }
}

impl Fence {
    pub fn new(value: u64) -> Self {
        Self(value)
    }

    pub fn as_micros(self) -> u64 {
        self.0
    }

    pub(crate) fn next_at(self, local_now: SystemTime) -> Self {
        let micros = local_now
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros();
        let micros = u64::try_from(micros).unwrap_or(u64::MAX);
        Self(micros.max(self.0.saturating_add(1)))
    }
}

impl Failure {
    pub(crate) fn new(kind: &'static str, error: impl Display) -> Self {
        Self {
            kind,
            message: format!("{error:#}"),
        }
    }
}
