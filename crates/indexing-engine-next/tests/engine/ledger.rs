use std::collections::BTreeMap;

use indexing_engine_next::TaskId;
use indexing_engine_next::ledger::{Ledger, LedgerEntry, LogLedger, TaskEnd, TaskResult};
use indexing_engine_next::{JobId, Key, Lane};
use uuid::Uuid;

use crate::support::LogCapture;

async fn record_and_capture(entry: LedgerEntry) -> String {
    let logs = LogCapture::default();
    let _logging = logs.install();

    LogLedger
        .record(entry)
        .await
        .expect("the log ledger records the entry");

    logs.text()
}

#[tokio::test]
async fn a_dead_letter_logs_its_worker_attempts_and_reason() {
    let end = TaskEnd {
        job: JobId::new(Uuid::from_u128(1)),
        task: TaskId::new(Uuid::from_u128(2)),
        worker: "namespace.deletion".to_owned(),
        key: Key::new("namespace", 9),
        lane: Lane::DEFAULT,
        attempts: 5,
        rows: BTreeMap::new(),
        result: TaskResult::DeadLetter {
            class: "failed",
            reason: "the store did not answer".to_owned(),
        },
    };

    let logs = record_and_capture(LedgerEntry::TaskEnded(end)).await;

    assert!(logs.contains("WARN"), "{logs}");
    for expected in [
        "namespace.deletion",
        "attempt=5",
        "dead_letter",
        "failed",
        "the store did not answer",
    ] {
        assert!(logs.contains(expected), "{expected} is missing from {logs}");
    }
}
