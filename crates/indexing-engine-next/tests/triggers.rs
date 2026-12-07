mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::backend::StreamEvent;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{Engine, EngineConfig};
use parking_lot::Mutex;
use support::{SECOND, TestPlanner, TestWorker, tenant};
use tokio::sync::Notify;

#[derive(Default)]
struct SmallBatchPlanner;

#[derive(Default)]
struct WildcardPlanner;

#[derive(Default)]
struct FlakyPlanner {
    failures_left: AtomicUsize,
}

#[async_trait]
impl Planner for SmallBatchPlanner {
    const NAME: &'static str = "small.batch.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["tasks.changed"],
            batch: 2,
            linger: 5 * SECOND,
        }]
    }

    async fn plan(&self, ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        submit_events(ctx, fired)
    }
}

#[async_trait]
impl Planner for FlakyPlanner {
    const NAME: &'static str = "flaky.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["tasks.changed"],
            batch: 10,
            linger: SECOND,
        }]
    }

    async fn plan(&self, ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        let failed = self
            .failures_left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if failed.is_ok() {
            return Err(anyhow!("the source of truth did not answer").into());
        }
        submit_events(ctx, fired)
    }
}

#[async_trait]
impl Planner for WildcardPlanner {
    const NAME: &'static str = "wildcard.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["orbit.external.changed.>", "orbit.*.renamed"],
            batch: 10,
            linger: SECOND,
        }]
    }

    async fn plan(&self, ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        submit_events(ctx, fired)
    }
}

fn submit_events(ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
    let tasks: Vec<u64> = match fired {
        Fired::Events(batch) => batch.decode()?,
        Fired::Manual { .. } | Fired::Sweep { .. } | Fired::Timer(_) => return Ok(()),
    };
    for task in tasks {
        ctx.submit::<TestWorker>(tenant(), task);
    }
    Ok(())
}

fn flaky(failures: usize) -> FlakyPlanner {
    FlakyPlanner {
        failures_left: AtomicUsize::new(failures),
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_trigger_plans_its_events_once_the_linger_ends() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default());
    }));

    kit.publish_events("tasks.changed", &[1u64, 2]).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "2s test.worker/default task:1 submitted",
            "2s test.worker/default task:2 submitted",
            "2s test.worker/default task:1 started attempt 1",
            "2s test.worker/default task:1 done",
            "2s test.worker/default task:2 started attempt 1",
            "2s test.worker/default task:2 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_trigger_plans_at_once_when_its_batch_is_full() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(SmallBatchPlanner);
    }));

    kit.publish_events("tasks.changed", &[1u64, 2, 3]).await;
    kit.run_until_idle().await;

    let submits: Vec<String> = kit
        .timeline()
        .into_iter()
        .filter(|line| line.ends_with("submitted"))
        .collect();
    assert_eq!(
        submits,
        [
            "0s test.worker/default task:1 submitted",
            "0s test.worker/default task:2 submitted",
            "5s test.worker/default task:3 submitted",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_plan_gets_its_events_again_after_a_backoff() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(TestWorker::default()).planner(flaky(1));
    }));

    kit.publish_events("tasks.changed", &[1u64]).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "1s flaky.planner plan failed, retry in 1s: the source of truth did not answer",
            "2s test.worker/default task:1 submitted",
            "2s test.worker/default task:1 started attempt 1",
            "2s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_plan_that_keeps_failing_drops_its_events_after_five_tries() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(flaky(usize::MAX));
    }));

    kit.publish_events("tasks.changed", &[1u64]).await;
    kit.run_until_idle().await;

    assert_eq!(
        kit.timeline(),
        [
            "1s flaky.planner plan failed, retry in 1s: the source of truth did not answer",
            "2s flaky.planner plan failed, retry in 10s: the source of truth did not answer",
            "12s flaky.planner plan failed, retry in 1m: the source of truth did not answer",
            "1m12s flaky.planner plan failed, retry in 5m: the source of truth did not answer",
            "6m12s flaky.planner plan failed, dropped 1 event: the source of truth did not answer",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_trigger_matches_wildcard_subjects() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(WildcardPlanner);
    }));

    kit.publish_events("orbit.external.changed.project.7", &[1u64])
        .await;
    kit.publish_events("orbit.group.renamed", &[2u64]).await;
    kit.publish_events("orbit.group.moved", &[3u64]).await;
    kit.run_until_idle().await;

    let submits: Vec<String> = kit
        .timeline()
        .into_iter()
        .filter(|line| line.ends_with("submitted"))
        .collect();
    assert_eq!(
        submits,
        [
            "1s test.worker/default task:1 submitted",
            "1s test.worker/default task:2 submitted",
        ]
    );
}

#[derive(Clone, Default)]
struct RawPayloadPlanner {
    payloads: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[async_trait]
impl Planner for RawPayloadPlanner {
    const NAME: &'static str = "raw.payload.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["siphon.projects"],
            batch: 10,
            linger: SECOND,
        }]
    }

    async fn plan(&self, _ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        match fired {
            Fired::Events(batch) => {
                let mut payloads = self.payloads.lock();
                payloads.extend(batch.payloads().map(<[u8]>::to_vec));
            }
            Fired::Manual { .. } | Fired::Sweep { .. } | Fired::Timer(_) => {}
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_planner_reads_the_raw_payloads_of_events_in_a_format_of_another_system() {
    let planner = RawPayloadPlanner::default();
    let payloads = Arc::clone(&planner.payloads);
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.planner(planner);
    }));
    let compressed = b"\x28\xb5\x2f\xfd\x00".to_vec();
    let event = StreamEvent {
        subject: "siphon.projects".to_owned(),
        payload: compressed.clone(),
        lane: None,
    };

    kit.backend()
        .events
        .publish(event)
        .await
        .expect("the stream takes the event");
    kit.run_until_idle().await;

    assert_eq!(*payloads.lock(), [compressed]);
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_during_linger_returns_pulled_events_to_the_stream() {
    let memory = MemoryBackend::default();
    let backend = memory.backend();
    let config = EngineConfig {
        planner: true,
        ..EngineConfig::default()
    };
    let first = Engine::builder()
        .config(config)
        .module(|engine| {
            engine
                .worker(TestWorker::default())
                .planner(SmallBatchPlanner);
        })
        .build(backend.clone())
        .expect("the engine builds");
    let stop = Arc::new(Notify::new());
    let serving = tokio::spawn({
        let engine = first.clone();
        let stop = Arc::clone(&stop);
        async move { engine.serve(stop.notified()).await }
    });
    tokio::task::yield_now().await;

    backend
        .events
        .publish(StreamEvent {
            subject: "tasks.changed".to_owned(),
            payload: b"1".to_vec(),
            lane: None,
        })
        .await
        .expect("the stream takes the event");
    tokio::time::sleep(SECOND).await;
    stop.notify_one();
    serving
        .await
        .expect("serve joins")
        .expect("serve stops cleanly");

    let second = Testkit::start_on(
        Engine::builder().module(|engine| {
            engine
                .worker(TestWorker::default())
                .planner(SmallBatchPlanner);
        }),
        memory,
        backend,
    );
    second.run_until_idle().await;

    assert_eq!(
        second.timeline(),
        [
            "1s test.worker/default task:1 submitted",
            "1s test.worker/default task:1 started attempt 1",
            "1s test.worker/default task:1 done",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_fresh_event_in_a_mixed_batch_keeps_its_own_retry_budget() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(flaky(usize::MAX));
    }));

    kit.publish_events("tasks.changed", &[1u64]).await;
    tokio::time::sleep(Duration::from_secs(6 * 60 + 11) + Duration::from_millis(500)).await;
    kit.publish_events("tasks.changed", &[2u64]).await;
    kit.run_until_idle().await;

    let dropped_counts: Vec<String> = kit
        .timeline()
        .into_iter()
        .filter(|line| line.contains("dropped"))
        .collect();
    assert_eq!(
        dropped_counts.len(),
        2,
        "each event drops only after its own 5 tries: {:?}",
        kit.timeline()
    );
    assert!(
        dropped_counts
            .iter()
            .all(|line| line.contains("dropped 1 event:")),
        "a fresh event must not drop with an exhausted redelivery: {:?}",
        kit.timeline()
    );
}

#[derive(Clone, Default)]
struct LongLingerPlanner {
    seen: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[async_trait]
impl Planner for LongLingerPlanner {
    const NAME: &'static str = "long.linger.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["linger.events"],
            batch: 10,
            linger: Duration::from_secs(45),
        }]
    }

    async fn plan(&self, _ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        if let Fired::Events(batch) = fired {
            self.seen
                .lock()
                .extend(batch.payloads().map(<[u8]>::to_vec));
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_linger_longer_than_the_ack_wait_delivers_each_event_once() {
    let planner = LongLingerPlanner::default();
    let seen = Arc::clone(&planner.seen);
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.planner(planner);
    }));

    kit.publish_events("linger.events", &[1u64]).await;
    kit.run_until_idle().await;

    assert_eq!(seen.lock().len(), 1);
}
