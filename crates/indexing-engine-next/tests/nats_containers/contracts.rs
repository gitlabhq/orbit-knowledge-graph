use futures::TryStreamExt;
use std::fmt::Debug;
use std::time::{Duration, UNIX_EPOCH};

use testcontainers::ContainerAsync;
use testcontainers_modules::nats::Nats;
use uuid::Uuid;

use crate::server::{connect_to_empty_nats, delete_every_stream};
use indexing_engine_next::TaskId;
use indexing_engine_next::backend::{Backend, TimerKey};
use indexing_engine_next::backend::{
    DeleteOutcome, Revision, Versioned, VersionedStore, WriteOutcome,
};
use indexing_engine_next::backend::{Delivery, TaskMessage, TaskProgress, WorkerKey};
use indexing_engine_next::backend::{EventConsumer, EventDelivery, EventStream, StreamEvent};
use indexing_engine_next::lease::{Fence, HeldLease, HolderId, Lease};
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::testkit::simulation::SimulatedNats;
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
    Memory(MemoryBackend),
    Simulated(SimulatedNats),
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
            Self::Simulated(world) => world.backend(),
            Self::Nats(nats) => nats.backend.clone(),
        }
    }

    fn ack_wait(&self) -> Duration {
        match self {
            Self::Memory(memory) => memory.ack_wait(),
            Self::Simulated(world) => world.ack_wait(),
            Self::Nats(_) => SETTINGS.ack_wait.get(),
        }
    }

    async fn wait(&self, duration: Duration) {
        match self {
            Self::Memory(_) => tokio::time::sleep(duration).await,
            Self::Simulated(world) => world.wait_whole_ticks_in(duration).await,
            Self::Nats(_) => tokio::time::sleep(duration).await,
        }
    }

    async fn wipe(&mut self) {
        match self {
            Self::Memory(memory) => memory.wipe(),
            Self::Simulated(world) => world.wipe(),
            Self::Nats(nats) => delete_every_stream(&nats.client).await,
        }
    }

    async fn restart_after_wipe(&mut self) {
        match self {
            Self::Memory(_) | Self::Simulated(_) => {}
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
    check_every_contract(Harness::Memory(MemoryBackend::default())).await;
}

#[tokio::test(start_paused = true)]
async fn the_simulated_backend_keeps_every_contract() {
    check_every_contract(Harness::Simulated(SimulatedNats::default())).await;
}

#[tokio::test]
async fn the_nats_backend_keeps_every_contract() {
    check_every_contract(Harness::start_nats().await).await;
}

#[tokio::test]
async fn the_nats_bucket_forgets_a_deleted_entry() {
    let nats = NatsHarness::start().await;
    let progress = nats.backend.progress.clone();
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

async fn check_every_contract(mut harness: Harness) {
    let backend = harness.backend();
    a_write_or_delete_needs_the_version_of_the_last_read(
        backend.leases.as_ref(),
        worker_key("compare-and-set"),
        lease("p1"),
        lease("p2"),
    )
    .await;
    a_write_or_delete_needs_the_version_of_the_last_read(
        backend.pending.as_ref(),
        worker_key("compare-and-set"),
        task_message(1),
        task_message(2),
    )
    .await;
    a_write_or_delete_needs_the_version_of_the_last_read(
        backend.progress.as_ref(),
        TaskId::new(Uuid::from_u128(40)),
        progress_of(1),
        progress_of(2),
    )
    .await;
    let timer = TimerKey {
        planner: "contract.planner".to_owned(),
        timer: "refresh".to_owned(),
    };
    a_write_or_delete_needs_the_version_of_the_last_read(backend.timers.as_ref(), timer, 1, 2)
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
    store: &dyn VersionedStore<K, V>,
    key: K,
    first: V,
    second: V,
) where
    V: Clone + Debug + PartialEq,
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
        .leases
        .read(&key)
        .await
        .expect("the store reads the key");
    expect_written(
        backend
            .leases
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
        .leases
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
        progress: None,
        input: b"{\"id\":1}".to_vec(),
    }
}

fn lane_of(message: &TaskMessage) -> LaneId {
    LaneId::new(message.worker.clone(), message.lane.clone())
}

const LINGER: Duration = Duration::from_millis(300);
const SIPHON_SUBJECT: &str = "siphon.contract.projects";

#[tokio::test(start_paused = true)]
async fn the_memory_event_stream_keeps_every_contract() {
    check_every_event_contract(&Harness::Memory(MemoryBackend::default())).await;
}

#[tokio::test]
async fn the_nats_event_stream_keeps_every_contract() {
    check_every_event_contract(&Harness::start_nats().await).await;
}

#[tokio::test]
async fn the_nats_event_stream_reads_a_stream_that_another_system_owns() {
    let harness = NatsHarness::start().await;
    let jetstream = create_siphon_stream(&harness).await;
    let events = harness
        .backend
        .events
        .clone()
        .expect("NATS has an event stream");
    let reader = consumer("siphon", &[SIPHON_SUBJECT], 10);
    let opened = pull_events_within(events.as_ref(), &reader, Duration::from_millis(200)).await;
    assert!(
        opened.is_none(),
        "the stream of the other system starts empty"
    );

    publish_to_siphon(&jetstream, b"\x28\xb5\x2f\xfd").await;
    let delivery = pull_events_within(events.as_ref(), &reader, Duration::from_secs(2)).await;

    let delivery = delivery.expect("the consumer reads the stream of the other system");
    assert_eq!(delivery.events[0].payload, b"\x28\xb5\x2f\xfd");
    assert_eq!(delivery.events[0].lane, None);
}

#[tokio::test]
async fn a_nats_event_consumer_of_a_stream_that_another_system_owns_starts_at_new_events() {
    let harness = NatsHarness::start().await;
    let jetstream = create_siphon_stream(&harness).await;
    publish_to_siphon(&jetstream, b"before").await;
    let events = harness
        .backend
        .events
        .clone()
        .expect("NATS has an event stream");
    let reader = consumer("siphon-new", &[SIPHON_SUBJECT], 10);

    let opened = pull_events_within(events.as_ref(), &reader, Duration::from_millis(500)).await;
    publish_to_siphon(&jetstream, b"after").await;
    let delivery = pull_events_within(events.as_ref(), &reader, Duration::from_secs(2)).await;

    assert!(
        opened.is_none(),
        "the datalake backfill holds the history, so the consumer skips it"
    );
    let delivery = delivery.expect("the consumer reads the events after it opened");
    assert_eq!(payloads_of(&delivery), [b"after"]);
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

#[tokio::test]
async fn a_nats_event_consumer_of_a_subject_that_no_stream_holds_fails() {
    let harness = NatsHarness::start().await;
    let events = harness
        .backend
        .events
        .clone()
        .expect("NATS has an event stream");

    let pulled = events
        .pull(&consumer("nowhere", &["nobody.publishes.here"], 10))
        .await;

    let message = pulled
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
    assert!(message.contains("nobody.publishes.here"), "{message}");
}

async fn check_every_event_contract(harness: &Harness) {
    let events = harness
        .backend()
        .events
        .expect("the backend has an event stream");
    let events = events.as_ref();
    a_consumer_reads_only_its_subjects_in_order(events).await;
    a_full_batch_comes_at_once_and_holds_back_the_next_one(harness, events).await;
    a_short_batch_comes_after_its_linger(harness, events).await;
    a_negative_ack_brings_the_batch_back_after_its_delay_with_its_count(harness, events).await;
    two_consumers_of_one_subject_each_read_every_event(events).await;
}

async fn a_consumer_reads_only_its_subjects_in_order(events: &dyn EventStream) {
    publish_events(events, "orbit.done.order.a", &[1, 2]).await;
    publish_events(events, "orbit.done.order.b", &[3]).await;
    publish_events(events, "orbit.done.order.c", &[4]).await;

    let reader = consumer("order", &["orbit.done.order.a", "orbit.done.order.c"], 3);
    let delivery = pull_events_within(events, &reader, Duration::from_secs(2)).await;

    let delivery = delivery.expect("the consumer reads its subjects");
    assert_eq!(payloads_of(&delivery), [b"1", b"2", b"4"]);
    assert_eq!(delivery.events[2].lane, Some(Lane::BACKFILL));
    delivery
        .in_flight
        .ack()
        .await
        .expect("the stream takes the ack");
}

async fn a_full_batch_comes_at_once_and_holds_back_the_next_one(
    harness: &Harness,
    events: &dyn EventStream,
) {
    publish_events(events, "orbit.done.batch", &[1, 2, 3]).await;
    let reader = consumer("batch", &["orbit.done.batch"], 2);

    let first = pull_events_within(events, &reader, LINGER / 2).await;
    let first = first.expect("a full batch does not wait for its linger");
    assert_eq!(payloads_of(&first), [b"1", b"2"]);
    let held = pull_events_within(events, &reader, LINGER * 2).await;
    assert!(
        held.is_none(),
        "the next batch waits for the ack of the first"
    );

    first
        .in_flight
        .ack()
        .await
        .expect("the stream takes the ack");
    harness.wait(LINGER).await;
    let next = pull_events_within(events, &reader, LINGER * 3).await;
    let next = next.expect("the ack frees the next batch");
    assert_eq!(payloads_of(&next), [b"3"]);
    next.in_flight
        .ack()
        .await
        .expect("the stream takes the ack");
}

async fn a_short_batch_comes_after_its_linger(harness: &Harness, events: &dyn EventStream) {
    publish_events(events, "orbit.done.linger", &[1]).await;
    let reader = consumer("linger", &["orbit.done.linger"], 10);

    let early = pull_events_within(events, &reader, LINGER / 3).await;
    assert!(early.is_none(), "a short batch waits for its linger");
    harness.wait(LINGER).await;
    let late = pull_events_within(events, &reader, LINGER * 3).await;

    let late = late.expect("a short batch comes once its linger ends");
    assert_eq!(payloads_of(&late), [b"1"]);
    late.in_flight
        .ack()
        .await
        .expect("the stream takes the ack");
}

async fn a_negative_ack_brings_the_batch_back_after_its_delay_with_its_count(
    harness: &Harness,
    events: &dyn EventStream,
) {
    publish_events(events, "orbit.done.nack", &[1, 2]).await;
    let reader = consumer("nack", &["orbit.done.nack"], 2);
    let first = pull_events_within(events, &reader, Duration::from_secs(2)).await;
    let first = first.expect("the consumer reads the batch");

    first
        .in_flight
        .nack(LINGER * 2)
        .await
        .expect("the stream takes the negative ack");
    let early = pull_events_within(events, &reader, LINGER / 2).await;
    assert!(early.is_none(), "a batch comes back only after its delay");
    harness.wait(LINGER * 2).await;
    let again = pull_events_within(events, &reader, Duration::from_secs(2)).await;

    let again = again.expect("the batch comes back");
    assert_eq!(payloads_of(&again), [b"1", b"2"]);
    assert_eq!(again.delivery_count, 2);
    again
        .in_flight
        .ack()
        .await
        .expect("the stream takes the ack");
}

async fn two_consumers_of_one_subject_each_read_every_event(events: &dyn EventStream) {
    publish_events(events, "orbit.done.fanout", &[1, 2]).await;

    for name in ["fanout-a", "fanout-b"] {
        let reader = consumer(name, &["orbit.done.fanout"], 2);
        let delivery = pull_events_within(events, &reader, Duration::from_secs(2)).await;
        let delivery = delivery.expect("each consumer reads the subject");
        assert_eq!(payloads_of(&delivery), [b"1", b"2"]);
        delivery
            .in_flight
            .ack()
            .await
            .expect("the stream takes the ack");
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
    window: Duration,
) -> Option<EventDelivery> {
    match tokio::time::timeout(window, events.pull(reader)).await {
        Ok(pulled) => Some(pulled.expect("the consumer pulls")),
        Err(_) => None,
    }
}

fn consumer(name: &str, subjects: &[&str], batch: usize) -> EventConsumer {
    EventConsumer {
        name: format!("contract-{name}"),
        subjects: subjects
            .iter()
            .map(|subject| (*subject).to_owned())
            .collect(),
        batch,
        linger: LINGER,
    }
}

fn payloads_of(delivery: &EventDelivery) -> Vec<&[u8]> {
    delivery
        .events
        .iter()
        .map(|event| event.payload.as_slice())
        .collect()
}
