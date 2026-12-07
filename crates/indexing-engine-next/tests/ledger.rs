use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};

use indexing_engine_next::TaskId;
use indexing_engine_next::ledger::{Ledger, LedgerEntry, LogLedger, TaskEnd, TaskResult};
use indexing_engine_next::{JobId, Key, Lane, Tenant};
use uuid::Uuid;

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl io::Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn record_and_capture(entry: LedgerEntry) -> String {
    let buffer = Buffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .finish();
    let _logging = tracing::subscriber::set_default(subscriber);

    LogLedger
        .record(entry)
        .await
        .expect("the log ledger records the entry");

    String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap()
}

#[tokio::test]
async fn a_dead_letter_logs_its_worker_attempts_and_reason() {
    let end = TaskEnd {
        job: JobId::new(Uuid::from_u128(1)),
        task: TaskId::new(Uuid::from_u128(2)),
        tenant: Tenant::new("tenant-1"),
        worker: "namespace.deletion".to_owned(),
        key: Key::new("namespace", 9),
        lane: Lane::DEFAULT,
        attempts: 5,
        rows: BTreeMap::new(),
        result: TaskResult::DeadLetter {
            class: "failed",
            reason: "the store did not answer".to_owned(),
        },
        input: b"{}".to_vec(),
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
