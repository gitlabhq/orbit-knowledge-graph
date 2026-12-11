use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

#[async_trait]
pub trait Clock: Send + Sync {
    async fn now_micros(&self) -> i64;
}

pub struct SystemClock;

#[async_trait]
impl Clock for SystemClock {
    async fn now_micros(&self) -> i64 {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX)
    }
}
