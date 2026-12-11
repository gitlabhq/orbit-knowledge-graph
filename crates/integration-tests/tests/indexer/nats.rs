use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use indexer::dead_letter::{DEAD_LETTER_STREAM, DeadLetterEnvelope};
use indexer::locking::INDEXING_LOCKS_BUCKET;
use indexer::metrics::EngineMetrics;
use indexer::nats::NatsBroker;
use indexer::nats::versioning::{
    MANAGED_BUCKETS, NATS_VERSIONER, NatsVersioner, gc_idle_release_streams,
};
use indexer::orchestrator::Trigger;
use indexer::orchestrator::max_deliveries::MaxDeliveriesReconciler;
use indexer::topic::INDEXER_STREAM;
use indexer::types::{Envelope, Event, Subscription};
use nats_client::{KvBucketConfig, KvPutOptions};
use orbit_server_config::NatsConfiguration;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::common::start_nats as start_nats_container;

const TEST_STREAM: &str = "test_stream";
const TEST_SUBJECT: &str = "test.events";
const DLQ_SOURCE_STREAM: &str = "dlq_source_stream";
const DLQ_SOURCE_SUBJECT_FILTER: &str = "code.task.indexing.requested.*.*";
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct TestEvent {
    id: String,
    value: i32,
}

impl Event for TestEvent {
    fn subscription() -> Subscription {
        Subscription::new(TEST_STREAM, TEST_SUBJECT)
    }
}

fn default_config(url: &str) -> NatsConfiguration {
    NatsConfiguration {
        url: url.to_string(),
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    }
}

async fn connect_broker(config: &NatsConfiguration) -> NatsBroker {
    NatsBroker::connect(config)
        .await
        .expect("failed to connect broker")
}

async fn create_test_stream(url: &str) {
    let client = async_nats::connect(format!("nats://{url}"))
        .await
        .expect("failed to connect to NATS");

    let jetstream = async_nats::jetstream::new(client);

    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: NATS_VERSIONER.stream(TEST_STREAM),
            subjects: vec![
                NATS_VERSIONER.subject(&format!("{TEST_SUBJECT}.>")),
                NATS_VERSIONER.subject(TEST_SUBJECT),
            ],
            ..Default::default()
        })
        .await
        .expect("failed to create stream");
}

async fn publish_event(broker: &NatsBroker, subscription: &Subscription, id: &str, value: i32) {
    let event = TestEvent {
        id: id.to_string(),
        value,
    };
    let envelope = Envelope::new(&event).expect("failed to create envelope");
    broker
        .publish(subscription, &envelope)
        .await
        .expect("failed to publish");
}

fn delivered_envelope(subject: &str, id: &str) -> Envelope {
    let event = TestEvent {
        id: id.to_string(),
        value: 1,
    };
    let mut envelope = Envelope::new(&event).expect("failed to create envelope");
    envelope.subject = Arc::from(subject);
    envelope.attempt = 5;
    envelope
}

async fn receive_event(
    subscription: &mut (
             impl StreamExt<Item = Result<indexer::nats::NatsMessage, indexer::nats::NatsError>> + Unpin
         ),
) -> TestEvent {
    let message = tokio::time::timeout(RECEIVE_TIMEOUT, subscription.next())
        .await
        .expect("timed out waiting for message")
        .expect("subscription ended")
        .expect("failed to receive message");

    let event: TestEvent = message.envelope.to_event().expect("failed to deserialize");
    message.ack().await.expect("failed to ack");
    event
}

async fn assert_stream_not_exists(url: &str, stream_name: &str) {
    let jetstream = jetstream_client(url).await;
    let result = jetstream.get_stream(stream_name).await;
    assert!(result.is_err(), "stream '{stream_name}' should not exist");
}

async fn stream_config(url: &str, stream_name: &str) -> async_nats::jetstream::stream::Config {
    let jetstream = jetstream_client(url).await;
    let mut stream = jetstream
        .get_stream(stream_name)
        .await
        .unwrap_or_else(|_| panic!("stream '{stream_name}' should exist"));
    let info = stream.info().await.expect("failed to get stream info");
    info.config.clone()
}

async fn assert_stream_has_subjects(url: &str, stream_name: &str, expected_subjects: &[&str]) {
    let config = stream_config(url, stream_name).await;

    for subject in expected_subjects {
        assert!(
            config.subjects.contains(&subject.to_string()),
            "stream '{stream_name}' should contain subject '{subject}', got {:?}",
            config.subjects
        );
    }
}

async fn get_dead_letter(
    url: &str,
    subject: &str,
) -> async_nats::jetstream::message::StreamMessage {
    let jetstream = jetstream_client(url).await;
    let stream = jetstream
        .get_stream(&NATS_VERSIONER.stream(DEAD_LETTER_STREAM))
        .await
        .expect("dead letter stream should exist");

    stream
        .get_last_raw_message_by_subject(subject)
        .await
        .unwrap_or_else(|_| panic!("dead letter subject '{subject}' should exist"))
}

async fn dead_letter_subject_counts(url: &str) -> BTreeMap<String, usize> {
    let jetstream = jetstream_client(url).await;
    let stream = jetstream
        .get_stream(&NATS_VERSIONER.stream(DEAD_LETTER_STREAM))
        .await
        .expect("dead letter stream should exist");

    let mut subjects = stream
        .info_with_subjects(&NATS_VERSIONER.subject(&format!("dlq.{DLQ_SOURCE_STREAM}.>")))
        .await
        .expect("failed to fetch dead letter subjects");

    let mut counts = BTreeMap::new();
    while let Some((subject, count)) = subjects
        .try_next()
        .await
        .expect("failed to read dead letter subject")
    {
        counts.insert(subject, count);
    }

    counts
}

async fn jetstream_client(url: &str) -> async_nats::jetstream::Context {
    let client = async_nats::connect(format!("nats://{url}"))
        .await
        .expect("failed to connect to NATS");
    async_nats::jetstream::new(client)
}

async fn versioned_stream(url: &str, stream_name: &str) -> async_nats::jetstream::stream::Stream {
    jetstream_client(url)
        .await
        .get_stream(&NATS_VERSIONER.stream(stream_name))
        .await
        .expect("stream should exist")
}

fn simple_envelope(id: &str) -> Envelope {
    let event = TestEvent {
        id: id.to_string(),
        value: 1,
    };
    Envelope::new(&event).expect("failed to create envelope")
}

async fn expect_delivery(
    subscription: &mut (
             impl StreamExt<Item = Result<indexer::nats::NatsMessage, indexer::nats::NatsError>> + Unpin
         ),
    timeout: Duration,
) -> indexer::nats::NatsMessage {
    tokio::time::timeout(timeout, subscription.next())
        .await
        .expect("timed out waiting for delivery")
        .expect("subscription ended")
        .expect("failed to receive message")
}

async fn assert_no_delivery(
    subscription: &mut (
             impl StreamExt<Item = Result<indexer::nats::NatsMessage, indexer::nats::NatsError>> + Unpin
         ),
    within: Duration,
    context: &str,
) {
    match tokio::time::timeout(within, subscription.next()).await {
        Err(_elapsed) => {}
        Ok(Some(_)) => panic!("unexpected delivery: {context}"),
        Ok(None) => panic!("subscription ended before timeout: {context}"),
    }
}

async fn publish_and_exhaust_redelivery(
    broker: &NatsBroker,
    subscription: &Subscription,
    id: &str,
    ack_wait: Duration,
    max_deliver: u32,
) -> indexer::nats::NatsSubscription {
    broker
        .publish(subscription, &simple_envelope(id))
        .await
        .expect("initial dispatch publish failed");

    let mut messages = broker
        .subscribe(subscription, Arc::new(EngineMetrics::new()))
        .await
        .expect("failed to subscribe");

    for expected_attempt in 1..=max_deliver {
        let delivered = expect_delivery(&mut messages, ack_wait * 3).await;
        assert_eq!(delivered.envelope.attempt, expected_attempt);
        drop(delivered);
    }

    assert_no_delivery(
        &mut messages,
        ack_wait * 3,
        "message must never be redelivered again once max_deliver is exhausted",
    )
    .await;

    messages
}

#[tokio::test]
async fn dead_letters_use_delivered_subject_for_wildcard_subscriptions() {
    let (_container, url) = start_nats_container().await;
    let broker = connect_broker(&default_config(&url)).await;
    let subscription = Subscription::new(DLQ_SOURCE_STREAM, DLQ_SOURCE_SUBJECT_FILTER)
        .dead_letter_on_exhaustion(true);

    broker
        .ensure_streams(std::slice::from_ref(&subscription))
        .await
        .expect("failed to create streams");

    let first = delivered_envelope("code.task.indexing.requested.278964.bWFzdGVy", "a");
    broker
        .publish_dead_letter(&subscription, &first, "first failure")
        .await
        .expect("failed to publish first dead letter");

    let second = delivered_envelope("code.task.indexing.requested.80602550.bWFpbg", "b");
    broker
        .publish_dead_letter(&subscription, &second, "second failure")
        .await
        .expect("failed to publish second dead letter");

    let first_subject = NATS_VERSIONER.subject(&format!(
        "dlq.{DLQ_SOURCE_STREAM}.code.task.indexing.requested.278964.bWFzdGVy"
    ));
    let first_dead_letter = get_dead_letter(&url, &first_subject).await;
    assert_eq!(first_dead_letter.subject.to_string(), first_subject);
    let first_payload: DeadLetterEnvelope =
        serde_json::from_slice(&first_dead_letter.payload).expect("failed to parse dead letter");
    assert_eq!(
        first_payload.original_subject,
        "code.task.indexing.requested.278964.bWFzdGVy"
    );

    let second_subject = NATS_VERSIONER.subject(&format!(
        "dlq.{DLQ_SOURCE_STREAM}.code.task.indexing.requested.80602550.bWFpbg"
    ));
    let second_dead_letter = get_dead_letter(&url, &second_subject).await;
    assert_eq!(second_dead_letter.subject.to_string(), second_subject);
    let second_payload: DeadLetterEnvelope =
        serde_json::from_slice(&second_dead_letter.payload).expect("failed to parse dead letter");
    assert_eq!(
        second_payload.original_subject,
        "code.task.indexing.requested.80602550.bWFpbg"
    );

    let wildcard_subject = NATS_VERSIONER.subject(&format!(
        "dlq.{DLQ_SOURCE_STREAM}.code.task.indexing.requested.*.*"
    ));
    let subject_counts = dead_letter_subject_counts(&url).await;
    assert_eq!(
        subject_counts,
        BTreeMap::from([(first_subject.clone(), 1), (second_subject.clone(), 1),])
    );
    assert!(
        !subject_counts.contains_key(&wildcard_subject),
        "dead letters should not be stored under the wildcard subscription subject"
    );
}

#[tokio::test]
async fn repeat_failures_for_one_subject_all_reach_the_dead_letter_queue() {
    let (_container, url) = start_nats_container().await;
    let broker = connect_broker(&default_config(&url)).await;
    let subscription = Subscription::new(DLQ_SOURCE_STREAM, DLQ_SOURCE_SUBJECT_FILTER)
        .dead_letter_on_exhaustion(true);

    broker
        .ensure_streams(std::slice::from_ref(&subscription))
        .await
        .expect("failed to create streams");

    let failing_subject = "code.task.indexing.requested.41490860.bWFpbg";
    for attempt in 0..3 {
        broker
            .publish_dead_letter(
                &subscription,
                &delivered_envelope(failing_subject, &format!("attempt-{attempt}")),
                &format!("failure {attempt}"),
            )
            .await
            .unwrap_or_else(|e| panic!("dead letter {attempt} should publish, got: {e}"));
    }

    let subject = NATS_VERSIONER.subject(&format!("dlq.{DLQ_SOURCE_STREAM}.{failing_subject}"));
    assert_eq!(
        dead_letter_subject_counts(&url).await,
        BTreeMap::from([(subject.clone(), 3)])
    );

    let latest: DeadLetterEnvelope =
        serde_json::from_slice(&get_dead_letter(&url, &subject).await.payload)
            .expect("failed to parse dead letter");
    assert_eq!(latest.last_error, "failure 2");
}

#[tokio::test]
async fn connect_to_nats() {
    let (_container, url) = start_nats_container().await;
    let config = default_config(&url);

    let result = NatsBroker::connect(&config).await;
    assert!(result.is_ok(), "should connect to NATS");
}

#[tokio::test]
async fn publish_and_subscribe() {
    let (_container, url) = start_nats_container().await;
    create_test_stream(&url).await;

    let broker = connect_broker(&default_config(&url)).await;
    let subscription = Subscription::new(TEST_STREAM, TEST_SUBJECT);

    let mut messages = broker
        .subscribe(&subscription, Arc::new(EngineMetrics::new()))
        .await
        .expect("failed to subscribe");

    publish_event(&broker, &subscription, "test-1", 42).await;

    let event = receive_event(&mut messages).await;
    assert_eq!(event.id, "test-1");
    assert_eq!(event.value, 42);
}

#[tokio::test]
async fn nack_redelivers_message() {
    let (_container, url) = start_nats_container().await;
    create_test_stream(&url).await;

    let broker = connect_broker(&default_config(&url)).await;
    let subscription = Subscription::new(TEST_STREAM, TEST_SUBJECT);

    let mut messages = broker
        .subscribe(&subscription, Arc::new(EngineMetrics::new()))
        .await
        .expect("failed to subscribe");

    publish_event(&broker, &subscription, "nack-test", 99).await;

    let first = tokio::time::timeout(RECEIVE_TIMEOUT, messages.next())
        .await
        .expect("timed out")
        .expect("ended")
        .expect("failed");

    first.nack().await.expect("failed to nack");

    let event = receive_event(&mut messages).await;
    assert_eq!(event.id, "nack-test");
}

#[tokio::test]
async fn nonexistent_stream() {
    let (_container, url) = start_nats_container().await;

    let broker = connect_broker(&default_config(&url)).await;

    let subscription = Subscription::new("nonexistent", "subject");
    let result = broker
        .subscribe(&subscription, Arc::new(EngineMetrics::new()))
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn multiple_streams() {
    let (_container, url) = start_nats_container().await;

    let jetstream = jetstream_client(&url).await;

    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "stream_a".to_string(),
            subjects: vec!["a.>".to_string()],
            ..Default::default()
        })
        .await
        .expect("create stream_a");

    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "stream_b".to_string(),
            subjects: vec!["b.>".to_string()],
            ..Default::default()
        })
        .await
        .expect("create stream_b");

    let broker = connect_broker(&default_config(&url)).await;

    let subscription_a = Subscription::new("stream_a", "a.events").manage_stream(false);
    let subscription_b = Subscription::new("stream_b", "b.events").manage_stream(false);

    let mut messages_a = broker
        .subscribe(&subscription_a, Arc::new(EngineMetrics::new()))
        .await
        .expect("sub a");
    let mut messages_b = broker
        .subscribe(&subscription_b, Arc::new(EngineMetrics::new()))
        .await
        .expect("sub b");

    publish_event(&broker, &subscription_a, "from-a", 1).await;
    publish_event(&broker, &subscription_b, "from-b", 2).await;

    let event_a = receive_event(&mut messages_a).await;
    let event_b = receive_event(&mut messages_b).await;

    assert_eq!(event_a.id, "from-a");
    assert_eq!(event_b.id, "from-b");
}

#[tokio::test]
async fn auto_creates_stream_with_configured_settings() {
    let (_container, url) = start_nats_container().await;

    let config = NatsConfiguration {
        url: url.clone(),
        auto_create_streams: true,
        stream_replicas: 1,
        stream_max_age_secs: Some(3600),
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };

    let broker = connect_broker(&config).await;

    let subscription = Subscription::new("auto_created_stream", "auto.events");
    broker
        .ensure_streams(&[subscription])
        .await
        .expect("failed to ensure streams");

    let versioned_stream = NATS_VERSIONER.stream("auto_created_stream");
    let versioned_subject = NATS_VERSIONER.subject("auto.events");
    assert_stream_has_subjects(&url, &versioned_stream, &[&versioned_subject]).await;

    let jetstream = jetstream_client(&url).await;
    let mut stream = jetstream
        .get_stream(&versioned_stream)
        .await
        .expect("stream should exist");
    let info = stream.info().await.expect("failed to get stream info");
    assert_eq!(info.config.max_age, Duration::from_secs(3600));
}

#[tokio::test]
async fn skips_creation_when_disabled() {
    let (_container, url) = start_nats_container().await;

    let config = NatsConfiguration {
        url: url.clone(),
        auto_create_streams: false,
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };

    let broker = connect_broker(&config).await;

    let subscription = Subscription::new("should_not_exist", "skip.events");
    broker
        .ensure_streams(&[subscription])
        .await
        .expect("ensure_streams should succeed even when disabled");

    assert_stream_not_exists(&url, &NATS_VERSIONER.stream("should_not_exist")).await;
}

#[tokio::test]
async fn updates_stream_config_during_rolling_update() {
    let (_container, url) = start_nats_container().await;

    let config_v1 = NatsConfiguration {
        url: url.clone(),
        auto_create_streams: true,
        stream_max_age_secs: Some(3600),
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };

    let broker_old = connect_broker(&config_v1).await;
    let subscription_v1 = Subscription::new(TEST_STREAM, TEST_SUBJECT);
    broker_old
        .ensure_streams(std::slice::from_ref(&subscription_v1))
        .await
        .expect("old broker should create stream");

    let mut old_subscription = broker_old
        .subscribe(&subscription_v1, Arc::new(EngineMetrics::new()))
        .await
        .expect("old broker should subscribe");

    let config_v2 = NatsConfiguration {
        url: url.clone(),
        auto_create_streams: true,
        stream_max_age_secs: Some(7200),
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };

    let broker_new = connect_broker(&config_v2).await;
    let subscription_v2_existing = Subscription::new(TEST_STREAM, TEST_SUBJECT);
    let subscription_v2_new = Subscription::new(TEST_STREAM, "test.new_subject");
    broker_new
        .ensure_streams(&[
            subscription_v2_existing.clone(),
            subscription_v2_new.clone(),
        ])
        .await
        .expect("new broker should update stream config while old consumer is active");

    let versioned_stream = NATS_VERSIONER.stream(TEST_STREAM);
    let updated = stream_config(&url, &versioned_stream).await;
    let versioned_subject = NATS_VERSIONER.subject(TEST_SUBJECT);
    let versioned_new_subject = NATS_VERSIONER.subject("test.new_subject");
    assert_stream_has_subjects(
        &url,
        &versioned_stream,
        &[&versioned_subject, &versioned_new_subject],
    )
    .await;
    assert_eq!(
        updated.max_age,
        Duration::from_secs(7200),
        "stream max_age should reflect the v2 config"
    );

    publish_event(&broker_new, &subscription_v2_existing, "after-update", 1).await;
    let event = receive_event(&mut old_subscription).await;
    assert_eq!(event.id, "after-update");

    let mut new_subscription = broker_new
        .subscribe(&subscription_v2_new, Arc::new(EngineMetrics::new()))
        .await
        .expect("new broker should subscribe to new subject");

    publish_event(&broker_new, &subscription_v2_new, "new-subject", 2).await;
    let new_event = receive_event(&mut new_subscription).await;
    assert_eq!(new_event.id, "new-subject");
}

#[tokio::test]
async fn in_progress_prevents_redelivery() {
    let (_container, url) = start_nats_container().await;
    create_test_stream(&url).await;

    let ack_wait = Duration::from_secs(5);
    let config = NatsConfiguration {
        url,
        ack_wait_secs: ack_wait.as_secs(),
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };

    let broker = NatsBroker::connect(&config)
        .await
        .expect("failed to connect");

    let subscription = Subscription::new(TEST_STREAM, TEST_SUBJECT);

    let mut messages = broker
        .subscribe(&subscription, Arc::new(EngineMetrics::new()))
        .await
        .expect("failed to subscribe");

    let event = TestEvent {
        id: "progress-test".to_string(),
        value: 7,
    };
    let envelope = Envelope::new(&event).expect("failed to create envelope");
    broker
        .publish(&subscription, &envelope)
        .await
        .expect("failed to publish");

    let message = tokio::time::timeout(Duration::from_secs(10), messages.next())
        .await
        .expect("timed out waiting for message")
        .expect("subscription ended")
        .expect("failed to receive message");

    let progress = message.progress_notifier();

    tokio::time::sleep(Duration::from_secs(3)).await;
    progress.notify_in_progress().await;

    tokio::time::sleep(Duration::from_secs(3)).await;

    let redelivery = tokio::time::timeout(Duration::from_secs(1), messages.next()).await;
    assert!(
        redelivery.is_err(),
        "message should NOT be redelivered after in-progress signal"
    );

    message.ack().await.expect("failed to ack");
}

#[tokio::test]
async fn subscribe_with_multi_level_wildcard_does_not_reject_durable_name() {
    let (_container, url) = start_nats_container().await;

    let config = NatsConfiguration {
        url,
        auto_create_streams: true,
        consumer_name: Some("gkg-indexer".to_string()),
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };
    let broker = connect_broker(&config).await;

    let subscription = Subscription::new("test_entity_stream", "sdlc.entity.indexing.requested.>");

    broker
        .ensure_streams(std::slice::from_ref(&subscription))
        .await
        .expect("ensure streams");

    let result = broker
        .subscribe(&subscription, Arc::new(EngineMetrics::new()))
        .await;

    assert!(
        result.is_ok(),
        "subscribing to a `>` subject must produce a legal durable name; got: {:?}",
        result.err(),
    );
}

async fn assert_recovers_after_consumer_deleted(consumer_name: Option<&str>) {
    let (_container, url) = start_nats_container().await;

    let mut config = default_config(&url);
    config.auto_create_streams = true;
    config.consumer_name = consumer_name.map(str::to_string);
    config.fetch_expires_secs = 1;
    let broker = connect_broker(&config).await;

    let subscription = TestEvent::subscription();
    broker
        .ensure_streams(std::slice::from_ref(&subscription))
        .await
        .expect("ensure streams");

    let mut sub = broker
        .subscribe(&subscription, Arc::new(EngineMetrics::new()))
        .await
        .expect("subscribe");

    publish_event(&broker, &subscription, "before-delete", 1).await;
    let first = receive_event(&mut sub).await;
    assert_eq!(first.id, "before-delete");

    let (stream_name, _) = NATS_VERSIONER.resolve_stream_and_subject(&subscription);
    let jetstream = jetstream_client(&url).await;
    let stream = jetstream
        .get_stream(&stream_name)
        .await
        .expect("get stream");
    let names: Vec<String> = stream
        .consumer_names()
        .map(|n| n.expect("consumer name"))
        .collect()
        .await;
    assert_eq!(names.len(), 1, "expected exactly one consumer");
    stream
        .delete_consumer(&names[0])
        .await
        .expect("delete consumer");

    publish_event(&broker, &subscription, "after-delete", 2).await;
    let second = receive_event(&mut sub).await;
    assert_eq!(second.id, "after-delete");

    broker.shutdown().await;
}

#[tokio::test]
async fn subscribe_recovers_after_consumer_deleted_without_forwarding_error() {
    assert_recovers_after_consumer_deleted(Some("recovery-test")).await;
}

#[tokio::test]
async fn subscribe_recovers_after_ephemeral_consumer_deleted_without_forwarding_error() {
    assert_recovers_after_consumer_deleted(None).await;
}

#[tokio::test]
async fn subscribe_recovers_after_ephemeral_consumer_deleted_between_pulls() {
    let (_container, url) = start_nats_container().await;

    let mut config = default_config(&url);
    config.auto_create_streams = true;
    config.consumer_name = None;
    config.fetch_expires_secs = 1;
    config.subscription_buffer_size = 1;
    let broker = connect_broker(&config).await;

    let subscription = Subscription::new("between_pull_stream", "between.pull.events.>");
    broker
        .ensure_streams(std::slice::from_ref(&subscription))
        .await
        .expect("ensure streams");

    let mut sub = broker
        .subscribe(&subscription, Arc::new(EngineMetrics::new()))
        .await
        .expect("subscribe");

    for i in 1..=3 {
        let sub_item = Subscription::new("between_pull_stream", format!("between.pull.events.{i}"));
        publish_event(&broker, &sub_item, &format!("queued-{i}"), i).await;
    }

    tokio::time::sleep(Duration::from_millis(1500)).await;

    let (stream_name, _) = NATS_VERSIONER.resolve_stream_and_subject(&subscription);
    let jetstream = jetstream_client(&url).await;
    let stream = jetstream
        .get_stream(&stream_name)
        .await
        .expect("get stream");
    let names: Vec<String> = stream
        .consumer_names()
        .map(|n| n.expect("consumer name"))
        .collect()
        .await;
    assert_eq!(names.len(), 1, "expected one ephemeral consumer");
    stream
        .delete_consumer(&names[0])
        .await
        .expect("delete ephemeral consumer between pulls");

    for i in 1..=3 {
        let received = receive_event(&mut sub).await;
        assert_eq!(received.id, format!("queued-{i}"));
    }

    let after_sub = Subscription::new("between_pull_stream", "between.pull.events.after");
    publish_event(&broker, &after_sub, "after-between-pull-delete", 4).await;

    let mut seen_after = false;
    for _ in 0..4 {
        let received = receive_event(&mut sub).await;
        if received.id == "after-between-pull-delete" {
            seen_after = true;
            break;
        }
    }
    assert!(
        seen_after,
        "expected message published after between-pull consumer deletion"
    );

    broker.shutdown().await;
}

#[tokio::test]
async fn release_gc_and_schema_cleanup_delete_their_own_entities() {
    let (_container, url) = start_nats_container().await;
    let client = async_nats::connect(format!("nats://{url}"))
        .await
        .expect("failed to connect to NATS");
    let jetstream = async_nats::jetstream::new(client.clone());

    let release = "test-fixture-release";
    let schema_version = 999;
    let v = NatsVersioner::new(release, schema_version);

    let stream_names = ["GKG_INDEXER", "GKG_DEAD_LETTERS"].map(|s| v.stream(s));
    let bucket_names = ["indexing_locks", "orbit_indexing_progress"].map(|b| v.bucket(b));

    for name in &stream_names {
        jetstream
            .create_stream(async_nats::jetstream::stream::Config {
                name: name.clone(),
                subjects: vec![format!("{name}.>")],
                ..Default::default()
            })
            .await
            .unwrap_or_else(|e| panic!("failed to create stream {name}: {e}"));
    }
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: format!("OTHER_APP_V{release}"),
            subjects: vec!["other-app.>".to_string()],
            ..Default::default()
        })
        .await
        .expect("failed to create foreign stream");
    for name in &bucket_names {
        jetstream
            .create_key_value(async_nats::jetstream::kv::Config {
                bucket: name.clone(),
                ..Default::default()
            })
            .await
            .unwrap_or_else(|e| panic!("failed to create bucket {name}: {e}"));
    }

    gc_idle_release_streams(&client, Duration::ZERO)
        .await
        .expect("gc_idle_release_streams failed");
    orbit_migrations::nats::cleanup_schema_version_buckets(
        &client,
        schema_version,
        MANAGED_BUCKETS,
    )
    .await
    .expect("cleanup_schema_version_buckets failed");

    for name in &stream_names {
        assert!(
            jetstream.get_stream(name).await.is_err(),
            "stream {name} should have been deleted by release GC",
        );
    }
    assert!(
        jetstream
            .get_stream(&format!("OTHER_APP_V{release}"))
            .await
            .is_ok(),
        "foreign stream must survive release GC",
    );
    for name in &bucket_names {
        assert!(
            jetstream.get_key_value(name).await.is_err(),
            "KV bucket {name} should have been deleted by cleanup_schema_state",
        );
    }
}

#[tokio::test]
async fn broker_kv_path_targets_versioned_bucket() {
    let (_container, url) = start_nats_container().await;
    let broker = connect_broker(&default_config(&url)).await;

    broker
        .ensure_kv_bucket_exists(INDEXING_LOCKS_BUCKET, KvBucketConfig::default())
        .await
        .expect("ensure bucket");
    broker
        .kv_put(
            INDEXING_LOCKS_BUCKET,
            "status.1.100",
            Bytes::from_static(b"payload"),
            KvPutOptions::default(),
        )
        .await
        .expect("kv_put");

    let round_trip = broker
        .kv_get(INDEXING_LOCKS_BUCKET, "status.1.100")
        .await
        .expect("kv_get")
        .expect("entry present");
    assert_eq!(round_trip.value, Bytes::from_static(b"payload"));

    let jetstream = jetstream_client(&url).await;
    let versioned = jetstream
        .get_key_value(&NATS_VERSIONER.bucket(INDEXING_LOCKS_BUCKET))
        .await
        .expect("versioned bucket should exist");
    let entry = versioned
        .get("status.1.100")
        .await
        .expect("get from versioned bucket")
        .expect("value present in versioned bucket");
    assert_eq!(entry, Bytes::from_static(b"payload"));

    assert!(
        jetstream
            .get_key_value(INDEXING_LOCKS_BUCKET)
            .await
            .is_err(),
        "broker must not create the unversioned bucket",
    );
}

#[tokio::test]
async fn cleanup_is_idempotent() {
    let (_container, url) = start_nats_container().await;
    let client = async_nats::connect(format!("nats://{url}"))
        .await
        .expect("failed to connect to NATS");

    gc_idle_release_streams(&client, Duration::ZERO)
        .await
        .expect("gc_idle_release_streams failed with no gkg streams present");
    orbit_migrations::nats::cleanup_schema_version_buckets(&client, 888, MANAGED_BUCKETS)
        .await
        .expect("cleanup_schema_version_buckets failed for non-existent schema version");
}

#[tokio::test]
async fn exhausted_message_blocks_redispatch_until_manually_deleted() {
    let (_container, url) = start_nats_container().await;

    let ack_wait = Duration::from_secs(2);
    let max_deliver: u32 = 3;
    let config = NatsConfiguration {
        url: url.clone(),
        ack_wait_secs: ack_wait.as_secs(),
        max_deliver: Some(max_deliver),
        fetch_expires_secs: 1,
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };
    let broker = connect_broker(&config).await;

    let stream_name = "stuck_message_stream";
    let subject = "stuck.namespace.indexing.requested.100.abc";
    let subscription = Subscription::new(stream_name, subject);
    broker
        .ensure_streams(std::slice::from_ref(&subscription))
        .await
        .expect("failed to create managed stream");

    let mut messages = publish_and_exhaust_redelivery(
        &broker,
        &subscription,
        "namespace-100",
        ack_wait,
        max_deliver,
    )
    .await;

    let redispatch = broker
        .publish(&subscription, &simple_envelope("namespace-100"))
        .await;
    assert!(
        matches!(redispatch, Err(indexer::nats::NatsError::PublishDuplicate)),
        "re-dispatch to the same subject should be rejected while the stuck message occupies its \
         slot, got {redispatch:?}"
    );

    let versioned_subject = NATS_VERSIONER.subject(subject);
    let stuck_stream = versioned_stream(&url, stream_name).await;
    let stuck = stuck_stream
        .get_last_raw_message_by_subject(&versioned_subject)
        .await
        .expect("stuck message should still be present in the stream");
    stuck_stream
        .delete_message(stuck.sequence)
        .await
        .expect("failed to delete stuck message");

    broker
        .publish(&subscription, &simple_envelope("namespace-100"))
        .await
        .expect("republish should succeed once the stuck message is removed");

    let recovered = expect_delivery(&mut messages, Duration::from_secs(10)).await;
    assert_eq!(
        recovered.envelope.attempt, 1,
        "republished message starts a fresh delivery count"
    );
    recovered
        .ack()
        .await
        .expect("failed to ack recovered message");
}

#[tokio::test]
async fn max_deliveries_reconciler_deletes_stuck_message_and_unblocks_subject() {
    let (_container, url) = start_nats_container().await;

    let ack_wait = Duration::from_secs(1);
    let max_deliver: u32 = 2;
    let config = NatsConfiguration {
        url: url.clone(),
        ack_wait_secs: ack_wait.as_secs(),
        max_deliver: Some(max_deliver),
        fetch_expires_secs: 1,
        ..orbit_server_config::AppConfig::embedded_defaults().nats
    };
    let broker = connect_broker(&config).await;

    let subject = "reconciler.namespace.indexing.requested.200.def";
    let subscription = Subscription::new(INDEXER_STREAM, subject);
    broker
        .ensure_streams(std::slice::from_ref(&subscription))
        .await
        .expect("failed to create managed stream");

    let advisory_client = async_nats::connect(format!("nats://{url}"))
        .await
        .expect("failed to connect advisory listener");
    let reconciler: Box<dyn Trigger> = Box::new(MaxDeliveriesReconciler::new(advisory_client));
    let cancel = CancellationToken::new();
    let reconciler_cancel = cancel.clone();
    let reconciler_handle = tokio::spawn(async move { reconciler.run(reconciler_cancel).await });

    tokio::time::sleep(Duration::from_millis(300)).await;

    let _messages = publish_and_exhaust_redelivery(
        &broker,
        &subscription,
        "namespace-200",
        ack_wait,
        max_deliver,
    )
    .await;

    let versioned_subject = NATS_VERSIONER.subject(subject);
    let stuck_stream = versioned_stream(&url, INDEXER_STREAM).await;
    let deleted = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if stuck_stream
                .get_last_raw_message_by_subject(&versioned_subject)
                .await
                .is_err()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        deleted.is_ok(),
        "reconciler should have deleted the exhausted message after observing the advisory"
    );

    broker
        .publish(&subscription, &simple_envelope("namespace-200"))
        .await
        .expect("republish should succeed once the reconciler frees the subject slot");

    cancel.cancel();
    reconciler_handle
        .await
        .expect("reconciler task panicked")
        .expect("reconciler run returned an error");
}

mod archive_lease {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use code_graph::v2::CancellationToken as CodeCancellationToken;
    use indexer::locking::{LockGuard, NatsLockService};
    use indexer::modules::code::LocalRepositoryCache;
    use indexer::modules::code::RepositoryCache;
    use indexer::modules::code::metrics::CodeMetrics;
    use indexer::modules::code::repository::{ArchiveLeases, LeaseError, LeaseSettings, slot_key};
    use indexer::nats::NatsServicesImpl;

    use super::*;

    const TTL: Duration = Duration::from_secs(3);

    async fn pod(url: &str, budget: usize, max_wait: Duration) -> (ArchiveLeases, Arc<NatsBroker>) {
        let broker = Arc::new(connect_broker(&default_config(url)).await);
        broker
            .ensure_kv_bucket_exists(INDEXING_LOCKS_BUCKET, KvBucketConfig::default())
            .await
            .expect("ensure bucket");
        let locks = Arc::new(NatsLockService::new(Arc::new(NatsServicesImpl::new(
            Arc::clone(&broker),
        ))));
        let settings = LeaseSettings {
            storage_budget: budget,
            tenant_budget: budget,
            ttl: TTL,
            max_wait,
        };
        let leases = ArchiveLeases::new(
            locks,
            settings,
            CodeCancellationToken::new(),
            CodeMetrics::default(),
        );
        (leases, broker)
    }

    #[tokio::test]
    async fn independent_pods_never_exceed_the_storage_budget() {
        let (_container, url) = start_nats_container().await;
        let budget = 2;
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        let mut downloads = Vec::new();
        for _ in 0..3 {
            let (leases, _broker) = pod(&url, budget, Duration::from_secs(60)).await;
            for _ in 0..3 {
                let leases = leases.clone();
                let (in_flight, peak) = (Arc::clone(&in_flight), Arc::clone(&peak));
                downloads.push(tokio::spawn(async move {
                    leases
                        .run(Some("gitaly-1"), async {
                            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(1500)).await;
                            in_flight.fetch_sub(1, Ordering::SeqCst);
                        })
                        .await
                }));
            }
        }
        for download in downloads {
            download
                .await
                .unwrap()
                .expect("every download gets a slot eventually");
        }

        assert_eq!(
            peak.load(Ordering::SeqCst),
            budget,
            "9 downloads over 3 pods must saturate, and never exceed, the budget"
        );
    }

    #[tokio::test]
    async fn a_full_storage_does_not_hold_back_another_storage() {
        let (_container, url) = start_nats_container().await;
        let (busy_pod, _b1) = pod(&url, 1, Duration::from_secs(1)).await;
        let (other_pod, _b2) = pod(&url, 1, Duration::from_secs(1)).await;
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let holder = tokio::spawn({
            let busy_pod = busy_pod.clone();
            async move {
                busy_pod
                    .run(Some("gitaly-1"), async {
                        let _ = release_rx.await;
                    })
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;

        let blocked = other_pod.run(Some("gitaly-1"), async {}).await;
        let unrelated = other_pod.run(Some("gitaly-2"), async {}).await;

        assert!(matches!(blocked, Err(LeaseError::Timeout { .. })));
        assert!(unrelated.is_ok());
        release_tx.send(()).unwrap();
        holder.await.unwrap().unwrap();
    }

    fn archive() -> Vec<u8> {
        use std::io::Write;
        let content: Vec<u8> = (0..200_000u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
            .collect();
        let mut tar = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        tar.append_data(&mut header, "src/a.rs", &content[..])
            .unwrap();
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(&tar.into_inner().unwrap()).unwrap();
        gz.finish().unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pod_that_loses_its_slot_to_another_pod_stops_streaming_the_archive() {
        let (_container, url) = start_nats_container().await;
        let (pod_a, _a) = pod(&url, 1, Duration::from_secs(1)).await;
        let (pod_b, broker_b) = pod(&url, 1, Duration::from_secs(20)).await;
        let archive = archive();
        let total_chunks = archive.len().div_ceil(64);
        let pulled = Arc::new(AtomicUsize::new(0));
        let stream: indexer::modules::code::repository::ByteStream = {
            let chunks: Vec<Bytes> = archive.chunks(64).map(Bytes::copy_from_slice).collect();
            let pulled = Arc::clone(&pulled);
            Box::pin(futures::stream::unfold(
                chunks.into_iter(),
                move |mut chunks| {
                    let pulled = Arc::clone(&pulled);
                    async move {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        let next = chunks.next()?;
                        pulled.fetch_add(1, Ordering::SeqCst);
                        Some((Ok(next), chunks))
                    }
                },
            ))
        };
        let cache_dir = tempfile::TempDir::new().unwrap();
        let cache = LocalRepositoryCache::new(
            cache_dir.path().to_path_buf(),
            u64::MAX,
            0,
            CodeMetrics::default(),
        );

        let download = tokio::spawn(async move {
            pod_a
                .run(Some("gitaly-1"), async move {
                    cache.extract_archive(stream).await.map(|_| ())
                })
                .await
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        broker_b
            .kv_delete(INDEXING_LOCKS_BUCKET, &slot_key(Some("gitaly-1"), 0))
            .await
            .expect("expire slot key");
        let (b_started_tx, b_started_rx) = tokio::sync::oneshot::channel::<()>();
        let (b_release_tx, b_release_rx) = tokio::sync::oneshot::channel::<()>();
        let b_download = tokio::spawn(async move {
            pod_b
                .run(Some("gitaly-1"), async {
                    let _ = b_started_tx.send(());
                    let _ = b_release_rx.await;
                })
                .await
        });
        b_started_rx.await.expect("pod B takes the slot");

        let outcome = tokio::time::timeout(Duration::from_secs(10), download)
            .await
            .expect("lost lease must end the download within a few heartbeats")
            .unwrap();
        let at_loss = pulled.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let later = pulled.load(Ordering::SeqCst);

        assert!(matches!(outcome, Err(LeaseError::Lost(_))));
        assert!(
            at_loss < total_chunks,
            "archive must still be streaming at loss"
        );
        assert!(
            later <= at_loss + 2,
            "stream kept flowing: {at_loss} -> {later}"
        );
        let entry = broker_b
            .kv_get(INDEXING_LOCKS_BUCKET, &slot_key(Some("gitaly-1"), 0))
            .await
            .expect("kv_get");
        assert!(
            entry.is_some(),
            "the new owner's key survives the old holder's loss"
        );
        b_release_tx.send(()).unwrap();
        b_download.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_crashed_pods_slot_is_recovered_after_the_ttl() {
        let (_container, url) = start_nats_container().await;
        let (survivor, broker) = pod(&url, 1, Duration::from_secs(30)).await;
        let locks = Arc::new(NatsLockService::new(Arc::new(NatsServicesImpl::new(
            broker,
        ))));
        LockGuard::acquire(locks, &slot_key(Some("gitaly-1"), 0), TTL)
            .await
            .unwrap()
            .expect("slot free")
            .abandon();

        let started = std::time::Instant::now();
        survivor
            .run(Some("gitaly-1"), async {})
            .await
            .expect("slot frees once the crashed lease expires");

        assert!(
            started.elapsed() >= Duration::from_secs(2),
            "must wait for expiry"
        );
        assert!(started.elapsed() < Duration::from_secs(15));
    }
}
