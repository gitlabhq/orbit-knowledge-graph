use std::time::Duration;

use anyhow::anyhow;
use async_nats::jetstream::context::GetStreamErrorKind;
use async_nats::jetstream::kv;
use async_nats::jetstream::stream::{self, RetentionPolicy, Stream};
use async_nats::jetstream::{self, ErrorCode};

use super::NatsSettings;
use crate::api::config::MAX_TASK_AGE;
use crate::api::lane::LaneId;
use crate::ports::dead_letter::DEAD_LETTER_DUPLICATE_WINDOW;

const TASK_STREAM: &str = "ORBIT_ENGINE_TASKS";
const TASK_SUBJECTS: &str = "orbit.engine.task.>";

const EVENT_STREAM: &str = "ORBIT_ENGINE_EVENTS";
const EVENT_SUBJECT: &str = "orbit.done.>";
const EVENT_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
const EVENT_MAX_BYTES: i64 = 256 * 1024 * 1024;

const DEAD_LETTER_STREAM: &str = "ORBIT_ENGINE_DEAD_LETTERS";
const DEAD_LETTER_SUBJECTS: &str = "orbit.engine.dlq.>";
const DEAD_LETTER_RETENTION: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const DEAD_LETTER_MAX_BYTES: i64 = 256 * 1024 * 1024;

const STATE_BUCKET: &str = "orbit_engine_state";
const STATE_STREAM: &str = "KV_orbit_engine_state";

const PROGRESS_BUCKET: &str = "orbit_engine_progress";
const PROGRESS_STREAM: &str = "KV_orbit_engine_progress";

pub(super) const DELETED_ENTRY_TTL: Duration = Duration::from_secs(1);

pub(super) struct OpenResources {
    pub(super) stream: Stream,
    pub(super) bucket: kv::Store,
    pub(super) progress_bucket: kv::Store,
    pub(super) opened: OpenedStreams,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct OpenedStreams {
    task: i128,
    events: i128,
    dead_letters: i128,
    state: i128,
    progress: i128,
}

pub(super) async fn open_resources(
    jetstream: &jetstream::Context,
    settings: &NatsSettings,
) -> anyhow::Result<OpenResources> {
    let stream = open_task_stream(jetstream, settings.replicas).await?;
    let events = open_limited_stream(
        jetstream,
        EVENT_STREAM,
        EVENT_SUBJECT,
        EVENT_RETENTION,
        EVENT_MAX_BYTES,
        Duration::ZERO,
        settings.replicas,
    )
    .await?;
    let dead_letters = open_limited_stream(
        jetstream,
        DEAD_LETTER_STREAM,
        DEAD_LETTER_SUBJECTS,
        DEAD_LETTER_RETENTION,
        DEAD_LETTER_MAX_BYTES,
        DEAD_LETTER_DUPLICATE_WINDOW,
        settings.replicas,
    )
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
        task: stream.cached_info().created.unix_timestamp_nanos(),
        events: events.created.unix_timestamp_nanos(),
        dead_letters: dead_letters.created.unix_timestamp_nanos(),
        state: bucket.stream.cached_info().created.unix_timestamp_nanos(),
        progress: progress_bucket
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

async fn open_task_stream(
    jetstream: &jetstream::Context,
    replicas: usize,
) -> anyhow::Result<Stream> {
    jetstream
        .create_or_update_stream(stream::Config {
            name: TASK_STREAM.to_owned(),
            subjects: vec![TASK_SUBJECTS.to_owned()],
            retention: RetentionPolicy::WorkQueue,
            num_replicas: replicas,
            ..Default::default()
        })
        .await?;
    Ok(jetstream.get_stream(TASK_STREAM).await?)
}

async fn open_limited_stream(
    jetstream: &jetstream::Context,
    name: &str,
    subject: &str,
    max_age: Duration,
    max_bytes: i64,
    duplicate_window: Duration,
    replicas: usize,
) -> anyhow::Result<stream::Info> {
    Ok(jetstream
        .create_or_update_stream(stream::Config {
            name: name.to_owned(),
            subjects: vec![subject.to_owned()],
            max_age,
            max_bytes,
            duplicate_window,
            num_replicas: replicas,
            ..Default::default()
        })
        .await?)
}

pub(super) fn lane_subject(lane: &LaneId) -> String {
    format!("orbit.engine.task.{}.{}", lane.worker(), lane.lane())
}

pub(super) fn dead_letter_subject(lane: &LaneId) -> String {
    format!("orbit.engine.dlq.{}.{}", lane.worker(), lane.lane())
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
    let Some(task) = read_stream_created(jetstream, TASK_STREAM).await? else {
        return Ok(None);
    };
    let Some(events) = read_stream_created(jetstream, EVENT_STREAM).await? else {
        return Ok(None);
    };
    let Some(dead_letters) = read_stream_created(jetstream, DEAD_LETTER_STREAM).await? else {
        return Ok(None);
    };
    let Some(state) = read_stream_created(jetstream, STATE_STREAM).await? else {
        return Ok(None);
    };
    let Some(progress) = read_stream_created(jetstream, PROGRESS_STREAM).await? else {
        return Ok(None);
    };
    Ok(Some(OpenedStreams {
        task,
        events,
        dead_letters,
        state,
        progress,
    }))
}

async fn read_stream_created(
    jetstream: &jetstream::Context,
    name: &str,
) -> anyhow::Result<Option<i128>> {
    let Some(stream) = find_stream(jetstream, name).await? else {
        return Ok(None);
    };
    Ok(Some(stream.cached_info().created.unix_timestamp_nanos()))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opened_streams_detects_a_change_on_any_stream() {
        let base = OpenedStreams {
            task: 10,
            events: 20,
            dead_letters: 25,
            state: 30,
            progress: 40,
        };

        assert_ne!(base, OpenedStreams { task: 11, ..base });
        assert_ne!(base, OpenedStreams { events: 21, ..base });
        assert_ne!(
            base,
            OpenedStreams {
                dead_letters: 26,
                ..base
            }
        );
        assert_ne!(base, OpenedStreams { state: 31, ..base });
        assert_ne!(
            base,
            OpenedStreams {
                progress: 41,
                ..base
            }
        );
    }
}
