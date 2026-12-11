use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use super::queue::{TaskMessage, embedded_json};
use crate::api::lane::Lane;
use crate::api::payload::{Key, Tenant};
use crate::api::{JobId, TaskId};

pub(crate) const DEAD_LETTER_DUPLICATE_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_REASON_BYTES: usize = 4_096;
const TRUNCATED_SUFFIX: &str = "...";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetter {
    pub task: TaskId,
    pub job: JobId,
    pub tenant: Tenant,
    pub worker: String,
    pub key: Key,
    pub lane: Lane,
    pub submitted_at: SystemTime,
    pub failed_at: SystemTime,
    pub attempts: u16,
    pub moves: u16,
    pub class: String,
    pub reason: String,
    #[serde(with = "embedded_json")]
    pub input: Vec<u8>,
}

#[async_trait]
pub trait DeadLetterQueue: Send + Sync {
    async fn publish(&self, letter: DeadLetter) -> anyhow::Result<()>;
}

impl DeadLetter {
    pub(crate) fn from_task(
        message: &TaskMessage,
        attempts: u16,
        class: &'static str,
        reason: String,
        failed_at: SystemTime,
    ) -> Self {
        Self {
            task: message.task,
            job: message.job,
            tenant: message.tenant.clone(),
            worker: message.worker.clone(),
            key: message.key.clone(),
            lane: message.lane.clone(),
            submitted_at: message.submitted_at,
            failed_at,
            attempts,
            moves: message.moves,
            class: class.to_owned(),
            reason: truncate_reason(reason),
            input: message.input.clone(),
        }
    }
}

fn truncate_reason(mut reason: String) -> String {
    if reason.len() <= MAX_REASON_BYTES {
        return reason;
    }
    let cutoff = reason.floor_char_boundary(MAX_REASON_BYTES - TRUNCATED_SUFFIX.len());
    reason.truncate(cutoff);
    reason.push_str(TRUNCATED_SUFFIX);
    reason
}
