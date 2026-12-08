use std::time::Duration;

use anyhow::anyhow;
use async_nats::jetstream::context::GetStreamErrorKind;
use async_nats::jetstream::kv;
use async_nats::jetstream::stream::{self, RetentionPolicy, Stream};
use async_nats::jetstream::{self, ErrorCode};

use super::NatsSettings;
use crate::api::config::MAX_TASK_AGE;
use crate::api::lane::LaneId;

const TASK_STREAM: &str = "ORBIT_ENGINE_TASKS";
const TASK_SUBJECTS: &str = "orbit.engine.task.>";
const EVENT_STREAM: &str = "ORBIT_ENGINE_EVENTS";
const EVENT_SUBJECT: &str = "orbit.done.>";
const EVENT_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
const EVENT_MAX_BYTES: i64 = 256 * 1024 * 1024;
const STATE_BUCKET: &str = "orbit_engine_state";
pub(super) const DELETED_ENTRY_TTL: Duration = Duration::from_secs(1);
const STATE_STREAM: &str = "KV_orbit_engine_state";
const PROGRESS_BUCKET: &str = "orbit_engine_progress";
const PROGRESS_STREAM: &str = "KV_orbit_engine_progress";

pub(super) struct OpenResources {
    pub(super) stream: Stream,
    pub(super) bucket: kv::Store,
    pub(super) progress_bucket: kv::Store,
    pub(super) opened: OpenedStreams,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct OpenedStreams {
    tasks_created_at: i128,
    events_created_at: i128,
    state_created_at: i128,
    progress_created_at: i128,
}

pub(super) async fn open_resources(
    jetstream: &jetstream::Context,
    settings: &NatsSettings,
) -> anyhow::Result<OpenResources> {
    jetstream
        .create_or_update_stream(stream::Config {
            name: TASK_STREAM.to_owned(),
            subjects: vec![TASK_SUBJECTS.to_owned()],
            retention: RetentionPolicy::WorkQueue,
            num_replicas: settings.replicas,
            ..Default::default()
        })
        .await?;
    let stream = jetstream.get_stream(TASK_STREAM).await?;
    let events = jetstream
        .create_or_update_stream(stream::Config {
            name: EVENT_STREAM.to_owned(),
            subjects: vec![EVENT_SUBJECT.to_owned()],
            max_age: EVENT_RETENTION,
            max_bytes: EVENT_MAX_BYTES,
            num_replicas: settings.replicas,
            ..Default::default()
        })
        .await?;
    let bucket = jetstream
        .create_or_update_key_value(kv::Config {
            bucket: STATE_BUCKET.to_owned(),
            history: 1,
            num_replicas: settings.replicas,
            limit_markers: Some(DELETED_ENTRY_TTL),
            ..Default::default()
        })
        .await?;
    let progress_bucket = jetstream
        .create_or_update_key_value(kv::Config {
            bucket: PROGRESS_BUCKET.to_owned(),
            history: 1,
            max_age: MAX_TASK_AGE,
            num_replicas: settings.replicas,
            limit_markers: Some(DELETED_ENTRY_TTL),
            ..Default::default()
        })
        .await?;
    let opened = OpenedStreams {
        tasks_created_at: stream.cached_info().created.unix_timestamp_nanos(),
        events_created_at: events.created.unix_timestamp_nanos(),
        state_created_at: bucket.stream.cached_info().created.unix_timestamp_nanos(),
        progress_created_at: progress_bucket
            .stream
            .cached_info()
            .created
            .unix_timestamp_nanos(),
    };
    Ok(OpenResources {
        stream,
        bucket,
        progress_bucket,
        opened,
    })
}

pub(super) fn lane_subject(lane: &LaneId) -> String {
    format!("orbit.engine.task.{}.{}", lane.worker(), lane.lane())
}

pub(super) fn consumer_name(lane: &LaneId) -> String {
    format!("engine-{}-{}", lane.worker().replace('.', "-"), lane.lane())
}

pub(super) fn event_consumer_name(consumer: &str) -> String {
    format!("engine-events-{}", consumer.replace(['.', '*', '>'], "-"))
}

pub(super) async fn wait_until_streams_change(
    jetstream: &jetstream::Context,
    opened: OpenedStreams,
    every: Duration,
) -> anyhow::Error {
    loop {
        tokio::time::sleep(every).await;
        match read_opened_streams(jetstream).await {
            Ok(Some(current)) if current == opened => continue,
            Ok(Some(_)) | Ok(None) => {
                return anyhow!(
                    "NATS lost the streams that this process opened, so it stops and a restart opens them again"
                );
            }
            Err(_) => continue,
        }
    }
}

async fn read_opened_streams(
    jetstream: &jetstream::Context,
) -> anyhow::Result<Option<OpenedStreams>> {
    let Some(tasks) = find_stream(jetstream, TASK_STREAM).await? else {
        return Ok(None);
    };
    let Some(events) = find_stream(jetstream, EVENT_STREAM).await? else {
        return Ok(None);
    };
    let Some(state) = find_stream(jetstream, STATE_STREAM).await? else {
        return Ok(None);
    };
    let Some(progress) = find_stream(jetstream, PROGRESS_STREAM).await? else {
        return Ok(None);
    };
    Ok(Some(OpenedStreams {
        tasks_created_at: tasks.cached_info().created.unix_timestamp_nanos(),
        events_created_at: events.cached_info().created.unix_timestamp_nanos(),
        state_created_at: state.cached_info().created.unix_timestamp_nanos(),
        progress_created_at: progress.cached_info().created.unix_timestamp_nanos(),
    }))
}

async fn find_stream(jetstream: &jetstream::Context, name: &str) -> anyhow::Result<Option<Stream>> {
    match jetstream.get_stream(name).await {
        Ok(stream) => Ok(Some(stream)),
        Err(error) => match error.kind() {
            GetStreamErrorKind::JetStream(source)
                if source.error_code() == ErrorCode::STREAM_NOT_FOUND =>
            {
                Ok(None)
            }
            _ => Err(error.into()),
        },
    }
}
