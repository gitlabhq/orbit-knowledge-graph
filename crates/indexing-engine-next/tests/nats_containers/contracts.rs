use futures::TryStreamExt;
use std::fmt::Debug;
use std::time::{Duration, UNIX_EPOCH};

use testcontainers::ContainerAsync;
use testcontainers_modules::nats::Nats;
use uuid::Uuid;

use crate::server::{connect_to_empty_nats, delete_every_stream};
use indexing_engine_next::TaskId;
use indexing_engine_next::backend::{
    Backend, DeadLetter, DeleteOutcome, Delivery, EventConsumer, EventDelivery, EventStream,
    PoolPermitKey, Revision, StartPolicy, StoreKey, StreamEvent, TaskMessage, TaskProgress,
    TimerKey, TypedStore, Versioned, WorkerKey, WriteOutcome,
};
use indexing_engine_next::lease::{Fence, HeldLease, HolderId, Lease};
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::{JobId, Key, MAX_TASK_AGE, NonZeroDuration, Tenant};
use indexing_engine_next::{Lane, LaneId};

const WORKER: &str = "contract.worker";
const SETTINGS: NatsSettings = NatsSettings {
    replicas: 1,
    ack_wait: NonZeroDuration::from_secs(2),
    idle_poll: NonZeroDuration::from_millis(50),
    fetch_expires: NonZeroDuration::from_millis(200),
    stream_check: NonZeroDuration::from_millis(200),
};

enum Harness {
    Memory(Box<MemoryBackend>),
    Nats(Box<NatsHarness>),
}

struct NatsHarness {
    client: async_nats::Client,
    backend: Backend,
    _container: Option<ContainerAsync<Nats>>,
}

impl NatsHarness {
    async fn start() -> Self {
        let (client, container) = connect_to_empty_nats().await;
        let backend = open_backend(client.clone(), SETTINGS)
            .await
            .expect("the first pod creates the NATS resources");
        Self {
            client,
            backend,
            _container: container,
        }
    }
}

impl Harness {
    async fn start_nats() -> Self {
        Self::Nats(Box::new(NatsHarness::start().await))
    }

    fn backend(&self) -> Backend {
        match self {
            Self::Memory(memory) => memory.backend(),
            Self::Nats(nats) => nats.backend.clone(),
        }
    }

    fn ack_wait(&self) -> Duration {
        match self {
            Self::Memory(memory) => memory.ack_wait(),
            Self::Nats(_) => SETTINGS.ack_wait.get(),
        }
    }

    async fn wait(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    async fn wipe(&mut self) {
        match self {
            Self::Memory(memory) => memory.wipe(),
            Self::Nats(nats) => delete_every_stream(&nats.client).await,
        }
    }

    async fn restart_after_wipe(&mut self) {
        match self {
            Self::Memory(_) => {}
            Self::Nats(nats) => {
                nats.backend = open_backend(nats.client.clone(), SETTINGS)
                    .await
                    .expect("a restarted pod creates the NATS resources again");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_memory_backend_keeps_every_contract() {
    check_every_contract(Harness::Memory(Box::default())).await;
}

#[tokio::test]
async fn the_nats_backend_keeps_every_contract() {
    check_every_contract(Harness::start_nats().await).await;
}

#[tokio::test]
async fn the_nats_bucket_forgets_a_deleted_entry() {
    let nats = NatsHarness::start().await;
    let progress = nats.backend.progress();
    let task = TaskId::new(Uuid::from_u128(41));

    let written = expect_written(progress.write(&task, Revision(0), &progress_of(1)).await);
    assert!(matches!(
        progress.delete(&task, written).await,
        Ok(DeleteOutcome::Deleted)
    ));
    tokio::time::sleep(Duration::from_secs(3)).await;

    let jetstream = async_nats::jetstream::new(nats.client.clone());
    let bucket = jetstream
        .get_stream("KV_orbit_engine_progress")
        .await
        .expect("the progress bucket exists");
    let subjects: Vec<(String, usize)> = bucket
        .info_with_subjects("$KV.orbit_engine_progress.progress.>")
        .await
        .expect("NATS lists the subjects of the bucket")
        .try_collect()
        .await
        .expect("NATS lists every subject");
    assert_eq!(subjects, []);
}

#[tokio::test]
async fn the_nats_progress_bucket_expires_each_entry_after_the_max_task_age() {
    let nats = NatsHarness::start().await;

    let jetstream = async_nats::jetstream::new(nats.client.clone());
    let mut bucket = jetstream
        .get_stream("KV_orbit_engine_progress")
        .await
        .expect("the progress bucket exists");
    let info = bucket
        .info()
        .await
        .expect("NATS describes the progress bucket");

    assert_eq!(info.config.max_age, MAX_TASK_AGE);
}

#[tokio::test]
async fn the_nats_dead_letter_stream_keeps_failed_tasks_and_deduplicates_by_task_id() {
    let nats = NatsHarness::start().await;
    let jetstream = async_nats::jetstream::new(nats.client.clone());
    let mut stream = jetstream
        .get_stream("ORBIT_ENGINE_DEAD_LETTERS")
        .await
        .expect("the dead-letter stream exists");
    let info = stream
        .info()
        .await
        .expect("NATS describes the dead-letter stream");
    assert_eq!(
        info.config.retention,
        async_nats::jetstream::stream::RetentionPolicy::Limits
    );
    assert_eq!(info.config.max_age, Duration::from_secs(30 * 24 * 60 * 60));
    assert_eq!(info.config.max_bytes, 256 * 1024 * 1024);
    assert_eq!(
        info.config.duplicate_window,
        Duration::from_secs(24 * 60 * 60)
    );

    let letter = DeadLetter {
        task: TaskId::new(Uuid::from_u128(77)),
        job: JobId::new(Uuid::from_u128(78)),
        tenant: Tenant::new("contract"),
        worker: WORKER.to_owned(),
        key: Key::new("contract", 77),
        lane: Lane::DEFAULT,
        submitted_at: UNIX_EPOCH + Duration::from_secs(1),
        failed_at: UNIX_EPOCH + Duration::from_secs(5),
        attempts: 5,
        moves: 0,
        class: "failed".to_owned(),
        reason: "the store did not answer".to_owned(),
        input: br#"{"id":77}"#.to_vec(),
    };
    nats.backend
        .dead_letters
        .publish(letter.clone())
        .await
        .expect("the dead-letter stream takes the letter");
    nats.backend
        .dead_letters
        .publish(letter.clone())
        .await
        .expect("the dead-letter stream deduplicates the retry");

    let info = stream
        .info()
        .await
        .expect("NATS reports the dead-letter count");
    assert_eq!(info.state.messages, 1);

    let raw = stream
        .get_raw_message(1)
        .await
        .expect("NATS returns the stored dead letter");
    assert_eq!(
        raw.subject.as_str(),
        format!("orbit.engine.dlq.{WORKER}.default")
    );
    let json: serde_json::Value =
        serde_json::from_slice(&raw.payload).expect("the dead letter is valid JSON");
    assert_eq!(json["input"], serde_json::json!({ "id": 77 }));
    let decoded: DeadLetter =
        serde_json::from_slice(&raw.payload).expect("the dead letter decodes");
    assert_eq!(decoded, letter);
}

async fn check_every_contract(mut harness: Harness) {
    let backend = harness.backend();
    a_write_or_delete_needs_the_version_of_the_last_read(
        &backend.leases(),
        worker_key("compare-and-set"),
        lease("p1"),
        lease("p2"),
    )
    .await;
    a_write_or_delete_needs_the_version_of_the_last_read(
        &backend.pending(),
        worker_key("compare-and-set"),
        task_message(1),
        task_message(2),
    )
    .await;
    a_write_or_delete_needs_the_version_of_the_last_read(
        &backend.progress(),
        TaskId::new(Uuid::from_u128(40)),
        progress_of(1),
        progress_of(2),
    )
    .await;
    let timer = TimerKey::Planner {
        planner: "contract.planner".to_owned(),
        timer: "refresh".to_owned(),
    };
    a_write_or_delete_needs_the_version_of_the_last_read(&backend.timers(), timer, 1, 2).await;
    a_write_or_delete_needs_the_version_of_the_last_read(
        &backend.pool_permits(),
        PoolPermitKey {
            pool: "contract.pool".to_owned(),
            key: Some("s1".to_owned()),
            seat: 0,
        },
        lease("p1"),
        lease("p2"),
    )
    .await;
    a_task_with_a_live_copy_is_published_once(&backend).await;
    a_lane_delivers_only_its_own_tasks(&backend).await;
    a_delivered_task_waits_for_its_ack_and_stays_gone_after_the_ack_wait(&harness).await;
    an_unacked_task_comes_back_after_the_ack_wait(&harness).await;
    a_negative_ack_brings_the_task_back_after_its_delay(&harness).await;
    a_progress_ack_restarts_the_ack_wait(&harness).await;
    a_restart_after_a_wipe_starts_from_empty_state(&mut harness).await;
}

async fn a_write_or_delete_needs_the_version_of_the_last_read<K, V>(
    store: &TypedStore<K, V>,
    key: K,
    first: V,
    second: V,
) where
    K: StoreKey,
    V: Clone + Debug + PartialEq + serde::Serialize + serde::de::DeserializeOwned,
{
    let empty = store.read(&key).await.expect("the store reads a new key");
    assert_eq!(empty.value, None);
    let empty_revision = empty.revision;

    let written = expect_written(store.write(&key, empty_revision, &first).await);
    assert!(written > empty_revision);
    let stale = store.write(&key, empty_revision, &second).await;
    assert!(matches!(stale, Ok(WriteOutcome::Conflict)));
    assert!(matches!(
        store.delete(&key, empty_revision).await,
        Ok(DeleteOutcome::Conflict)
    ));
    assert_eq!(
        store.read(&key).await.expect("the store reads the key"),
        Versioned {
            value: Some(first),
            revision: written
        }
    );

    assert!(matches!(
        store.delete(&key, written).await,
        Ok(DeleteOutcome::Deleted)
    ));
    let deleted = store.read(&key).await.expect("the store reads the key");
    assert_eq!(deleted.value, None);
    assert!(deleted.revision > written);
    expect_written(store.write(&key, deleted.revision, &second).await);
}

async fn a_task_with_a_live_copy_is_published_once(backend: &Backend) {
    let message = task_message(10);
    let lane = lane_of(&message);
    backend
        .queue
        .publish(message.clone())
        .await
        .expect("the queue takes the task");
    backend
        .queue
        .publish(message.clone())
        .await
        .expect("the queue takes the copy");

    let deliveries = pull_within(backend, &lane, Duration::from_secs(1)).await;
    let tasks: Vec<TaskId> = deliveries
        .iter()
        .map(|delivery| delivery.message.task)
        .collect();
    assert_eq!(tasks, [message.task]);
    assert_eq!(deliveries[0].message, message);
    deliveries[0]
        .in_flight
        .ack()
        .await
        .expect("the queue takes the ack");
}

async fn a_lane_delivers_only_its_own_tasks(backend: &Backend) {
    let live = task_message(30);
    let backfill = TaskMessage {
        lane: Lane::BACKFILL,
        ..task_message(31)
    };
    for message in [&live, &backfill] {
        backend
            .queue
            .publish(message.clone())
            .await
            .expect("the queue takes the task");
    }

    let on_live = pull_within(backend, &lane_of(&live), Duration::from_secs(1)).await;
    let on_backfill = pull_within(backend, &lane_of(&backfill), Duration::from_secs(1)).await;

    assert_eq!(task_ids(&on_live), [live.task]);
    assert_eq!(task_ids(&on_backfill), [backfill.task]);
    for delivery in on_live.iter().chain(&on_backfill) {
        delivery
            .in_flight
            .ack()
            .await
            .expect("the queue takes the ack");
    }
}

async fn a_delivered_task_waits_for_its_ack_and_stays_gone_after_the_ack_wait(harness: &Harness) {
    let (backend, lane, delivered) = publish_and_deliver(harness, 11).await;
    let in_flight = pull_within(&backend, &lane, harness.ack_wait() / 10).await;
    assert!(
        in_flight.is_empty(),
        "a task in flight is not delivered twice"
    );

    delivered
        .in_flight
        .ack()
        .await
        .expect("the queue takes the ack");
    harness.wait(harness.ack_wait() * 2).await;
    let acked = pull_within(&backend, &lane, harness.ack_wait() / 10).await;
    assert!(acked.is_empty(), "an acked task is gone");
}

async fn an_unacked_task_comes_back_after_the_ack_wait(harness: &Harness) {
    let (backend, lane, delivered) = publish_and_deliver(harness, 12).await;

    harness.wait(harness.ack_wait() / 2).await;
    let early = pull_within(&backend, &lane, harness.ack_wait() / 10).await;
    assert!(
        early.is_empty(),
        "a task comes back only after the ack wait"
    );

    harness.wait(harness.ack_wait()).await;
    let again = pull_within(&backend, &lane, harness.ack_wait()).await;
    assert_eq!(task_ids(&again), [delivered.message.task]);
    again[0]
        .in_flight
        .ack()
        .await
        .expect("the queue takes the ack");
}

async fn a_negative_ack_brings_the_task_back_after_its_delay(harness: &Harness) {
    let (backend, lane, delivered) = publish_and_deliver(harness, 13).await;

    delivered
        .in_flight
        .nack(harness.ack_wait() / 2)
        .await
        .expect("the queue takes the negative ack");
    let early = pull_within(&backend, &lane, harness.ack_wait() / 10).await;
    assert!(early.is_empty(), "a task comes back only after its delay");

    harness.wait(harness.ack_wait()).await;
    let again = pull_within(&backend, &lane, harness.ack_wait()).await;
    assert_eq!(task_ids(&again), [delivered.message.task]);
    again[0]
        .in_flight
        .ack()
        .await
        .expect("the queue takes the ack");
}

async fn a_progress_ack_restarts_the_ack_wait(harness: &Harness) {
    let (backend, lane, delivered) = publish_and_deliver(harness, 14).await;

    harness.wait(harness.ack_wait() * 6 / 10).await;
    delivered
        .in_flight
        .ack_progress()
        .await
        .expect("the queue takes the progress ack");
    harness.wait(harness.ack_wait() * 6 / 10).await;
    let kept = pull_within(&backend, &lane, harness.ack_wait() / 10).await;
    assert!(
        kept.is_empty(),
        "a progress ack keeps the task in flight past the first ack wait"
    );

    harness.wait(harness.ack_wait()).await;
    let again = pull_within(&backend, &lane, harness.ack_wait()).await;
    assert_eq!(task_ids(&again), [delivered.message.task]);
    again[0]
        .in_flight
        .ack()
        .await
        .expect("the queue takes the ack");
}

async fn publish_and_deliver(harness: &Harness, id: u128) -> (Backend, LaneId, Delivery) {
    let backend = harness.backend();
    let message = task_message(id);
    let lane = lane_of(&message);
    backend
        .queue
        .publish(message.clone())
        .await
        .expect("the queue takes the task");
    let mut delivered = pull_within(&backend, &lane, Duration::from_secs(1)).await;
    assert_eq!(task_ids(&delivered), [message.task]);
    (backend, lane, delivered.remove(0))
}

fn task_ids(deliveries: &[Delivery]) -> Vec<TaskId> {
    deliveries
        .iter()
        .map(|delivery| delivery.message.task)
        .collect()
}

async fn a_restart_after_a_wipe_starts_from_empty_state(harness: &mut Harness) {
    let backend = harness.backend();
    let key = worker_key("wipe");
    let entry = backend
        .leases()
        .read(&key)
        .await
        .expect("the store reads the key");
    expect_written(
        backend
            .leases()
            .write(&key, entry.revision, &lease("p1"))
            .await,
    );
    let message = task_message(20);
    backend
        .queue
        .publish(message.clone())
        .await
        .expect("the queue takes the task");

    harness.wipe().await;
    harness.restart_after_wipe().await;

    let backend = harness.backend();
    let after_wipe = backend
        .leases()
        .read(&key)
        .await
        .expect("the store reads the key");
    assert_eq!(after_wipe.value, None);
    let lost = pull_within(&backend, &lane_of(&message), Duration::from_secs(1)).await;
    assert!(lost.is_empty(), "a wipe loses every task");
}

async fn pull_within(backend: &Backend, lane: &LaneId, window: Duration) -> Vec<Delivery> {
    let started = tokio::time::Instant::now();
    loop {
        let deliveries = backend.queue.pull(lane, 10).await.expect("the lane pulls");
        if !deliveries.is_empty() || started.elapsed() >= window {
            return deliveries;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn expect_written(outcome: anyhow::Result<WriteOutcome>) -> Revision {
    match outcome {
        Ok(WriteOutcome::Written(version)) => version,
        Ok(WriteOutcome::Conflict) => panic!("the write conflicted"),
        Err(error) => panic!("the write failed: {error:#}"),
    }
}

fn worker_key(name: &str) -> WorkerKey {
    WorkerKey {
        worker: WORKER.to_owned(),
        key: Key::new("contract", name),
    }
}

fn lease(holder: &str) -> Lease {
    Lease::Held(HeldLease {
        holder: HolderId::new(holder),
        expires_at: UNIX_EPOCH + Duration::from_secs(60),
        fence: Fence::new(60_000),
    })
}

fn progress_of(attempts_used: u16) -> TaskProgress {
    TaskProgress {
        attempts_used,
        first_started_at: UNIX_EPOCH + Duration::from_secs(1),
        dead_letter: None,
    }
}

fn task_message(id: u128) -> TaskMessage {
    TaskMessage {
        task: TaskId::new(Uuid::from_u128(id)),
        job: JobId::new(Uuid::from_u128(id)),
        tenant: Tenant::new("contract"),
        worker: WORKER.to_owned(),
        key: Key::new("contract", id),
        lane: Lane::DEFAULT,
        submitted_at: UNIX_EPOCH + Duration::from_secs(1),
        moves: 0,
        input: b"{\"id\":1}".to_vec(),
    }
}

fn lane_of(message: &TaskMessage) -> LaneId {
    LaneId::new(message.worker.clone(), message.lane.clone())
}

const DELAY: Duration = Duration::from_millis(300);
const SIPHON_SUBJECT: &str = "siphon.contract.projects";

#[tokio::test(start_paused = true)]
async fn the_memory_event_stream_keeps_every_contract() {
    check_every_event_contract(&Harness::Memory(Box::default())).await;
}

#[tokio::test]
async fn the_nats_event_stream_keeps_every_contract() {
    check_every_event_contract(&Harness::start_nats().await).await;
}

#[tokio::test]
async fn the_nats_event_stream_reads_a_stream_that_another_system_owns() {
    let harness = NatsHarness::start().await;
    let jetstream = create_siphon_stream(&harness).await;
    let events = harness.backend.events.clone();
    let reader = consumer("siphon", &[SIPHON_SUBJECT], 10, StartPolicy::New);
    let opened = events
        .pull(&reader, 10)
        .await
        .expect("the consumer opens on the stream of the other system");
    assert!(
        opened.is_empty(),
        "the stream of the other system starts empty"
    );

    publish_to_siphon(&jetstream, b"\x28\xb5\x2f\xfd").await;
    let deliveries = pull_events_within(events.as_ref(), &reader, 1, Duration::from_secs(2)).await;

    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].event.payload, b"\x28\xb5\x2f\xfd");
    assert_eq!(deliveries[0].event.lane, None);
    ack_events(&deliveries).await;
}

#[tokio::test]
async fn a_nats_event_consumer_of_a_stream_that_another_system_owns_starts_at_new_events() {
    let harness = NatsHarness::start().await;
    let jetstream = create_siphon_stream(&harness).await;
    publish_to_siphon(&jetstream, b"before").await;
    let events = harness.backend.events.clone();
    let reader = consumer("siphon-new", &[SIPHON_SUBJECT], 10, StartPolicy::New);

    let opened = events
        .pull(&reader, 10)
        .await
        .expect("the consumer opens at new events");
    publish_to_siphon(&jetstream, b"after").await;
    let deliveries = pull_events_within(events.as_ref(), &reader, 1, Duration::from_secs(2)).await;

    assert!(
        opened.is_empty(),
        "the datalake backfill holds the history, so the consumer skips it"
    );
    assert_eq!(payloads_of(&deliveries), [b"after"]);
    ack_events(&deliveries).await;
}

#[tokio::test]
async fn a_nats_event_consumer_of_a_subject_that_no_stream_holds_fails() {
    let harness = NatsHarness::start().await;
    let events = harness.backend.events.clone();

    let pulled = events
        .pull(
            &consumer("nowhere", &["nobody.publishes.here"], 10, StartPolicy::New),
            10,
        )
        .await;

    let message = pulled
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
    assert!(message.contains("nobody.publishes.here"), "{message}");
}

#[tokio::test]
async fn a_nats_event_with_an_invalid_lane_header_is_dropped_without_blocking_other_events() {
    let harness = NatsHarness::start().await;
    let jetstream = async_nats::jetstream::new(harness.client.clone());
    let mut bad_headers = async_nats::HeaderMap::new();
    bad_headers.insert("Orbit-Lane", "bad/lane");
    jetstream
        .publish_with_headers(
            "orbit.done.bad_header",
            bad_headers,
            b"poison".as_slice().into(),
        )
        .await
        .expect("NATS takes the poison event")
        .await
        .expect("NATS stores the poison event");
    publish_events(
        harness.backend.events.as_ref(),
        "orbit.done.bad_header",
        &[2],
    )
    .await;
    let reader = consumer(
        "bad-header",
        &["orbit.done.bad_header"],
        10,
        StartPolicy::Beginning,
    );

    let deliveries = pull_events_within(
        harness.backend.events.as_ref(),
        &reader,
        1,
        Duration::from_secs(2),
    )
    .await;

    assert_eq!(payloads_of(&deliveries), [b"2"]);
    ack_events(&deliveries).await;
    tokio::time::sleep(SETTINGS.ack_wait.get() + Duration::from_millis(200)).await;
    let after_wait = harness
        .backend
        .events
        .pull(&reader, 10)
        .await
        .expect("the consumer pulls after ack wait");
    assert!(
        after_wait.is_empty(),
        "the terminated invalid-header event does not come back"
    );
}

#[tokio::test]
async fn a_moved_task_publishes_while_its_previous_copy_is_live_on_nats() {
    let harness = NatsHarness::start().await;
    a_moved_task_publishes_while_its_previous_copy_is_live(&harness.backend).await;
}

#[tokio::test(start_paused = true)]
async fn a_moved_task_publishes_while_its_previous_copy_is_live_in_memory() {
    let memory = MemoryBackend::default();
    a_moved_task_publishes_while_its_previous_copy_is_live(&memory.backend()).await;
}

async fn a_moved_task_publishes_while_its_previous_copy_is_live(backend: &Backend) {
    let first = task_message(60);
    let moved = TaskMessage {
        lane: Lane::BACKFILL,
        moves: 1,
        ..first.clone()
    };
    backend
        .queue
        .publish(first.clone())
        .await
        .expect("the queue takes the original task");
    let on_default = pull_within(backend, &lane_of(&first), Duration::from_secs(1)).await;
    assert_eq!(task_ids(&on_default), [first.task]);

    backend
        .queue
        .publish(moved.clone())
        .await
        .expect("the queue takes the moved copy");
    let on_backfill = pull_within(backend, &lane_of(&moved), Duration::from_secs(1)).await;

    assert_eq!(task_ids(&on_backfill), [moved.task]);
    for delivery in on_default.iter().chain(&on_backfill) {
        delivery
            .in_flight
            .ack()
            .await
            .expect("the queue takes the ack");
    }
}

async fn create_siphon_stream(harness: &NatsHarness) -> async_nats::jetstream::Context {
    let jetstream = async_nats::jetstream::new(harness.client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "SIPHON_CONTRACT".to_owned(),
            subjects: vec!["siphon.contract.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the other system creates its stream");
    jetstream
}

async fn publish_to_siphon(jetstream: &async_nats::jetstream::Context, payload: &'static [u8]) {
    jetstream
        .publish(SIPHON_SUBJECT, payload.into())
        .await
        .expect("the other system publishes")
        .await
        .expect("NATS stores the event");
}

async fn check_every_event_contract(harness: &Harness) {
    let events = harness.backend().events;
    let events = events.as_ref();
    a_consumer_reads_only_its_subjects_in_order(events).await;
    a_consumer_starting_at_new_events_skips_prior_events(events).await;
    in_flight_events_hold_back_later_ones_until_acked(events).await;
    nacked_events_hold_their_max_in_flight_slots_during_backoff(events).await;
    an_unacked_event_comes_back_after_the_ack_wait(harness, events).await;
    a_progress_ack_restarts_the_event_ack_wait(harness, events).await;
    a_negative_ack_brings_events_back_after_their_delay_with_their_count(harness, events).await;
    two_consumers_of_one_subject_each_read_every_event(events).await;
}

async fn a_consumer_reads_only_its_subjects_in_order(events: &dyn EventStream) {
    publish_events(events, "orbit.done.order.a", &[1, 2]).await;
    publish_events(events, "orbit.done.order.b", &[3]).await;
    publish_events(events, "orbit.done.order.c", &[4]).await;

    let reader = consumer(
        "order",
        &["orbit.done.order.a", "orbit.done.order.c"],
        3,
        StartPolicy::Beginning,
    );
    let deliveries = pull_events_within(events, &reader, 3, Duration::from_secs(2)).await;

    assert_eq!(payloads_of(&deliveries), [b"1", b"2", b"4"]);
    assert_eq!(deliveries[2].event.lane, Some(Lane::BACKFILL));
    ack_events(&deliveries).await;
}

async fn a_consumer_starting_at_new_events_skips_prior_events(events: &dyn EventStream) {
    publish_events(events, "orbit.done.new_only", &[1]).await;
    let reader = consumer("new-only", &["orbit.done.new_only"], 1, StartPolicy::New);

    let opened = events
        .pull(&reader, 1)
        .await
        .expect("the consumer opens at new events");
    publish_events(events, "orbit.done.new_only", &[2]).await;
    let deliveries = pull_events_within(events, &reader, 1, Duration::from_secs(2)).await;

    assert!(opened.is_empty(), "StartPolicy::New skips earlier events");
    assert_eq!(payloads_of(&deliveries), [b"2"]);
    ack_events(&deliveries).await;
}

async fn in_flight_events_hold_back_later_ones_until_acked(events: &dyn EventStream) {
    publish_events(events, "orbit.done.batch", &[1, 2, 3]).await;
    let reader = consumer("batch", &["orbit.done.batch"], 2, StartPolicy::Beginning);

    let first = pull_events_within(events, &reader, 2, Duration::from_secs(2)).await;
    assert_eq!(payloads_of(&first), [b"1", b"2"]);
    let held = pull_events_within(events, &reader, 1, DELAY).await;
    assert!(
        held.is_empty(),
        "max_in_flight holds back later events until acked"
    );

    ack_events(&first).await;
    let next = pull_events_within(events, &reader, 1, Duration::from_secs(2)).await;
    assert_eq!(payloads_of(&next), [b"3"]);
    ack_events(&next).await;
}

async fn nacked_events_hold_their_max_in_flight_slots_during_backoff(events: &dyn EventStream) {
    publish_events(events, "orbit.done.nack_cap", &[1, 2, 3]).await;
    let reader = consumer(
        "nack-cap",
        &["orbit.done.nack_cap"],
        2,
        StartPolicy::Beginning,
    );

    let first = pull_events_within(events, &reader, 2, Duration::from_secs(2)).await;
    assert_eq!(payloads_of(&first), [b"1", b"2"]);
    for delivery in &first {
        delivery
            .in_flight
            .nack(Duration::from_secs(5))
            .await
            .expect("the stream takes the negative ack");
    }

    let during_backoff = pull_events_within(events, &reader, 2, DELAY).await;
    assert!(
        during_backoff.is_empty(),
        "nacked events still count toward max_in_flight during backoff"
    );
}

async fn an_unacked_event_comes_back_after_the_ack_wait(
    harness: &Harness,
    events: &dyn EventStream,
) {
    publish_events(events, "orbit.done.unacked", &[1]).await;
    let reader = consumer(
        "unacked",
        &["orbit.done.unacked"],
        2,
        StartPolicy::Beginning,
    );
    let first = pull_events_within(events, &reader, 1, Duration::from_secs(2)).await;
    assert_eq!(payloads_of(&first), [b"1"]);

    harness.wait(harness.ack_wait() / 2).await;
    let early = events
        .pull(&reader, 1)
        .await
        .expect("the consumer pulls before ack wait");
    assert!(
        early.is_empty(),
        "an unacked event stays in flight until its ack wait ends"
    );

    harness.wait(harness.ack_wait()).await;
    let again = pull_events_within(events, &reader, 1, harness.ack_wait()).await;
    assert_eq!(payloads_of(&again), [b"1"]);
    assert_eq!(again[0].delivery_count, 2);
    ack_events(&again).await;
}

async fn a_progress_ack_restarts_the_event_ack_wait(harness: &Harness, events: &dyn EventStream) {
    publish_events(events, "orbit.done.progress", &[1]).await;
    let reader = consumer(
        "progress",
        &["orbit.done.progress"],
        2,
        StartPolicy::Beginning,
    );
    let first = pull_events_within(events, &reader, 1, Duration::from_secs(2)).await;
    assert_eq!(payloads_of(&first), [b"1"]);

    let half = harness.ack_wait() / 2;
    for _ in 0..3 {
        harness.wait(half).await;
        first[0]
            .in_flight
            .ack_progress()
            .await
            .expect("the stream takes the progress ack");
    }
    let still_in_flight = events
        .pull(&reader, 1)
        .await
        .expect("the consumer pulls while progress is acked");
    assert!(
        still_in_flight.is_empty(),
        "progress acks keep the event in flight"
    );
    ack_events(&first).await;
}

async fn a_negative_ack_brings_events_back_after_their_delay_with_their_count(
    harness: &Harness,
    events: &dyn EventStream,
) {
    publish_events(events, "orbit.done.nack", &[1, 2]).await;
    let reader = consumer("nack", &["orbit.done.nack"], 2, StartPolicy::Beginning);
    let first = pull_events_within(events, &reader, 2, Duration::from_secs(2)).await;
    assert_eq!(payloads_of(&first), [b"1", b"2"]);

    for delivery in &first {
        delivery
            .in_flight
            .nack(DELAY * 2)
            .await
            .expect("the stream takes the negative ack");
    }
    let early = pull_events_within(events, &reader, 1, DELAY / 2).await;
    assert!(
        early.is_empty(),
        "a nacked event comes back only after its delay"
    );
    harness.wait(DELAY * 2).await;
    let again = pull_events_within(events, &reader, 2, Duration::from_secs(2)).await;

    assert_eq!(payloads_of(&again), [b"1", b"2"]);
    assert!(again.iter().all(|delivery| delivery.delivery_count == 2));
    ack_events(&again).await;
}

async fn two_consumers_of_one_subject_each_read_every_event(events: &dyn EventStream) {
    publish_events(events, "orbit.done.fanout", &[1, 2]).await;

    for name in ["fanout-a", "fanout-b"] {
        let reader = consumer(name, &["orbit.done.fanout"], 2, StartPolicy::Beginning);
        let deliveries = pull_events_within(events, &reader, 2, Duration::from_secs(2)).await;
        assert_eq!(payloads_of(&deliveries), [b"1", b"2"]);
        ack_events(&deliveries).await;
    }
}

async fn publish_events(events: &dyn EventStream, subject: &str, payloads: &[u8]) {
    for payload in payloads {
        let event = StreamEvent {
            subject: subject.to_owned(),
            payload: payload.to_string().into_bytes(),
            lane: Some(Lane::BACKFILL),
        };
        events
            .publish(event)
            .await
            .expect("the stream takes the event");
    }
}

async fn pull_events_within(
    events: &dyn EventStream,
    reader: &EventConsumer,
    max: usize,
    window: Duration,
) -> Vec<EventDelivery> {
    let deadline = tokio::time::Instant::now() + window;
    let mut collected = Vec::new();
    while collected.len() < max {
        let pulled = events
            .pull(reader, max - collected.len())
            .await
            .expect("the consumer pulls");
        collected.extend(pulled);
        if collected.len() >= max {
            break;
        }
        let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
            break;
        };
        if remaining.is_zero() {
            break;
        }
        let _ = tokio::time::timeout(remaining, events.wait_for_ready(reader)).await;
    }
    collected
}

async fn ack_events(deliveries: &[EventDelivery]) {
    for delivery in deliveries {
        delivery
            .in_flight
            .ack()
            .await
            .expect("the stream takes the ack");
    }
}

fn consumer(
    name: &str,
    subjects: &[&str],
    max_in_flight: usize,
    start_from: StartPolicy,
) -> EventConsumer {
    EventConsumer {
        name: format!("contract-{name}"),
        subjects: subjects
            .iter()
            .map(|subject| (*subject).to_owned())
            .collect(),
        max_in_flight,
        start_from,
    }
}

fn payloads_of(deliveries: &[EventDelivery]) -> Vec<&[u8]> {
    deliveries
        .iter()
        .map(|delivery| delivery.event.payload.as_slice())
        .collect()
}

#[tokio::test]
async fn the_nats_pool_permit_store_isolates_named_empty_and_unknown_keys() {
    let harness = NatsHarness::start().await;
    let store = harness.backend.pool_permits();

    let keys = [
        (
            PoolPermitKey {
                pool: "storage".to_owned(),
                key: None,
                seat: 0,
            },
            "holder-unknown",
        ),
        (
            PoolPermitKey {
                pool: "storage".to_owned(),
                key: Some("unknown".to_owned()),
                seat: 0,
            },
            "holder-literal-unknown",
        ),
        (
            PoolPermitKey {
                pool: "storage".to_owned(),
                key: Some(String::new()),
                seat: 0,
            },
            "holder-empty",
        ),
    ];

    let mut revisions = Vec::new();
    for (key, holder) in &keys {
        let lease = Lease::Held(HeldLease {
            holder: HolderId::new(*holder),
            expires_at: UNIX_EPOCH + Duration::from_secs(60),
            fence: Fence::default(),
        });
        let WriteOutcome::Written(rev) = store
            .write(key, Revision(0), &lease)
            .await
            .expect("write pool permit key on NATS")
        else {
            panic!("fresh pool permit key {key:?} should write without conflict");
        };
        revisions.push(rev);
    }

    for (key, expected_holder) in &keys {
        let entry = store.read(key).await.expect("read pool permit key");
        match entry.value {
            Some(Lease::Held(held)) => assert_eq!(held.holder.as_str(), *expected_holder),
            other => panic!("unexpected entry for {key:?}: {other:?}"),
        }
    }

    for ((key, _), rev) in keys.iter().zip(revisions) {
        let deleted = store
            .delete(key, rev)
            .await
            .expect("delete pool permit key");
        assert!(matches!(deleted, DeleteOutcome::Deleted));
        let entry = store.read(key).await.expect("read deleted pool permit key");
        assert_eq!(entry.value, None);
    }
}

#[tokio::test]
async fn the_nats_task_queue_recovers_after_its_durable_consumer_is_deleted() {
    let harness = NatsHarness::start().await;
    let first = task_message(70);
    let lane = lane_of(&first);
    harness
        .backend
        .queue
        .publish(first.clone())
        .await
        .expect("the queue takes the first task");
    let initial = pull_within(&harness.backend, &lane, Duration::from_secs(2)).await;
    assert_eq!(task_ids(&initial), [first.task]);
    initial[0]
        .in_flight
        .ack()
        .await
        .expect("the queue takes the ack");

    let jetstream = async_nats::jetstream::new(harness.client.clone());
    let stream = jetstream
        .get_stream("ORBIT_ENGINE_TASKS")
        .await
        .expect("the task stream exists");
    stream
        .delete_consumer("engine-contract-worker-default")
        .await
        .expect("NATS deletes the durable task consumer");

    let second = task_message(71);
    harness
        .backend
        .queue
        .publish(second.clone())
        .await
        .expect("the queue takes the second task");

    let stale = harness.backend.queue.pull(&lane, 1).await;
    assert!(
        stale.is_err(),
        "the first pull against a deleted cached consumer reports the error and evicts it"
    );

    let recovered = pull_within(&harness.backend, &lane, Duration::from_secs(2)).await;
    assert_eq!(task_ids(&recovered), [second.task]);
    recovered[0]
        .in_flight
        .ack()
        .await
        .expect("the queue takes the recovered ack");
}
