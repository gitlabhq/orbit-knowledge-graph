use std::num::NonZeroU32;
use std::time::Duration;

use async_trait::async_trait;
use indexing_engine_next::backend::Backend;
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::{
    BuildError, Engine, EngineConfig, InvalidDuration, InvalidLane, InvalidLaneId, LaneConfig,
    LaneId, NonZeroDuration, TimerConfig, read_duration,
};
use orbit_server_config::{EngineNextConfiguration, EngineNextNats, IndexerModule};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::orchestrator::{Trigger, TriggerError};

pub struct EngineNextTrigger {
    engine: Engine,
}

struct EngineNextSetup {
    engine: EngineConfig,
    nats: NatsSettings,
}

#[derive(Debug, Error)]
pub enum EngineNextError {
    #[error(transparent)]
    Config(#[from] EngineNextConfigError),
    #[error("engine_next.modules lists {0}, which does not run on indexing-engine-next yet")]
    ModuleNotOnEngine(&'static str),
    #[error("indexing-engine-next could not open its NATS streams and buckets: {0}")]
    Nats(Box<dyn std::error::Error + Send + Sync>),
    #[error("indexing-engine-next rejected its config: {0}")]
    Build(#[from] BuildError),
}

#[derive(Debug, Error)]
pub enum EngineNextConfigError {
    #[error("engine_next.{field} is not a duration: {source}")]
    Duration {
        field: String,
        #[source]
        source: InvalidDuration,
    },
    #[error("engine_next.{field} must be above zero")]
    Zero { field: String },
    #[error("engine_next.lanes names an invalid lane: {0}")]
    Lane(#[from] InvalidLaneId),
    #[error("engine_next.{field} names an invalid lane: {source}")]
    TimeoutLane {
        field: String,
        #[source]
        source: InvalidLane,
    },
}

pub async fn build_on_nats(
    config: &EngineNextConfiguration,
    client: async_nats::Client,
) -> Result<Engine, EngineNextError> {
    let setup = read_engine_next_block(config)?;
    let backend = open_backend(client, setup.nats)
        .await
        .map_err(|error| EngineNextError::Nats(error.into()))?;
    build_engine(&config.modules, setup.engine, backend)
}

impl EngineNextTrigger {
    pub fn new(engine: Engine) -> Self {
        Self { engine }
    }
}

#[async_trait]
impl Trigger for EngineNextTrigger {
    fn name(&self) -> &str {
        "indexing_engine_next"
    }

    async fn run(self: Box<Self>, cancel: CancellationToken) -> Result<(), TriggerError> {
        self.engine
            .serve(cancel.cancelled())
            .await
            .map_err(|error| TriggerError::EngineNext(error.into()))
    }
}

fn build_engine(
    modules: &[IndexerModule],
    config: EngineConfig,
    backend: Backend,
) -> Result<Engine, EngineNextError> {
    reject_modules_without_engine_version(modules)?;
    Ok(Engine::builder().config(config).build(backend)?)
}

fn reject_modules_without_engine_version(modules: &[IndexerModule]) -> Result<(), EngineNextError> {
    match modules.first() {
        Some(module) => Err(EngineNextError::ModuleNotOnEngine((*module).into())),
        None => Ok(()),
    }
}

fn read_engine_next_block(
    config: &EngineNextConfiguration,
) -> Result<EngineNextSetup, EngineNextConfigError> {
    let mut engine = EngineConfig {
        planner: config.planner,
        ..EngineConfig::default()
    };
    for (timer, timer_config) in &config.timers {
        let every = read_nonzero(&timer_config.every, format!("timers.{timer}.every"))?;
        engine = engine.with_timer(timer.clone(), TimerConfig { every });
    }
    for (lane, lane_config) in &config.lanes {
        let slots =
            NonZeroU32::new(lane_config.slots).ok_or_else(|| EngineNextConfigError::Zero {
                field: format!("lanes.{lane}.slots"),
            })?;
        let timeout = read(&lane_config.timeout, format!("lanes.{lane}.timeout"))?;
        let mut built = LaneConfig::new(slots, timeout);
        if let Some(max_age) = &lane_config.max_age {
            built = built.max_age(read(max_age, format!("lanes.{lane}.max_age"))?);
        }
        if let Some(on_timeout) = &lane_config.on_timeout {
            let parsed =
                on_timeout
                    .parse()
                    .map_err(|source| EngineNextConfigError::TimeoutLane {
                        field: format!("lanes.{lane}.on_timeout"),
                        source,
                    })?;
            built = built.on_timeout(parsed);
        }
        engine = engine.with_lane(lane.parse::<LaneId>()?, built);
    }
    let nats = build_nats(&config.nats)?;
    Ok(EngineNextSetup { engine, nats })
}

fn build_nats(nats: &EngineNextNats) -> Result<NatsSettings, EngineNextConfigError> {
    let defaults = NatsSettings::default();
    let or_default = |text: &Option<String>, field: &str, default: NonZeroDuration| match text {
        Some(text) => read_nonzero(text, format!("nats.{field}")),
        None => Ok(default),
    };
    Ok(NatsSettings {
        replicas: nats
            .replicas
            .map_or(defaults.replicas, |replicas| replicas as usize),
        ack_wait: or_default(&nats.ack_wait, "ack_wait", defaults.ack_wait)?,
        idle_poll: or_default(&nats.idle_poll, "idle_poll", defaults.idle_poll)?,
        fetch_expires: or_default(&nats.fetch_expires, "fetch_expires", defaults.fetch_expires)?,
        stream_check: or_default(&nats.stream_check, "stream_check", defaults.stream_check)?,
    })
}

fn read(text: &str, field: String) -> Result<Duration, EngineNextConfigError> {
    read_duration(text).map_err(|source| EngineNextConfigError::Duration { field, source })
}

fn read_nonzero(text: &str, field: String) -> Result<NonZeroDuration, EngineNextConfigError> {
    let duration = read(text, field.clone())?;
    NonZeroDuration::new(duration).ok_or(EngineNextConfigError::Zero { field })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use indexing_engine_next::backend::{Delivery, TaskMessage, TaskQueue};
    use indexing_engine_next::testkit::memory::MemoryBackend;
    use indexing_engine_next::{BuildError, Lane};
    use orbit_server_config::{EngineNextLane, EngineNextTimer, IndexerModule};

    use super::*;

    fn deletion_config() -> EngineNextConfiguration {
        EngineNextConfiguration {
            modules: vec![IndexerModule::NamespaceDeletion],
            planner: true,
            timers: BTreeMap::from([(
                "namespace_deletion".to_owned(),
                EngineNextTimer {
                    every: "24h".to_owned(),
                },
            )]),
            lanes: BTreeMap::from([(
                "namespace.deletion/default".to_owned(),
                EngineNextLane {
                    slots: 1,
                    timeout: "12h".to_owned(),
                    max_age: None,
                    on_timeout: None,
                },
            )]),
            nats: EngineNextNats {
                ack_wait: Some("90s".to_owned()),
                ..EngineNextNats::default()
            },
        }
    }

    #[test]
    fn the_engine_next_block_builds_the_engine_config_and_its_nats_settings() {
        let setup = read_engine_next_block(&deletion_config()).unwrap();

        assert!(setup.engine.planner);
        let every = setup.engine.timers["namespace_deletion"].every.get();
        assert_eq!(every, Duration::from_secs(24 * 60 * 60));
        let lane = &setup.engine.lanes[&LaneId::new("namespace.deletion", Lane::DEFAULT)];
        assert_eq!(lane.timeout, Duration::from_secs(12 * 60 * 60));
        assert_eq!(setup.nats.ack_wait.get(), Duration::from_secs(90));
        assert_eq!(setup.nats.idle_poll, NatsSettings::default().idle_poll);
    }

    #[test]
    fn a_bad_duration_names_its_field() {
        let mut config = deletion_config();
        config
            .lanes
            .get_mut("namespace.deletion/default")
            .unwrap()
            .timeout = "12".to_owned();

        let error = read_engine_next_block(&config).err().unwrap();

        let message = error.to_string();
        assert!(
            message.contains("engine_next.lanes.namespace.deletion/default.timeout"),
            "{message}"
        );
    }

    fn build_on_memory(config: &EngineNextConfiguration) -> Result<Engine, EngineNextError> {
        let setup = read_engine_next_block(config)?;
        build_engine(
            &config.modules,
            setup.engine,
            MemoryBackend::default().backend(),
        )
    }

    #[test]
    fn a_listed_module_with_no_engine_version_stops_startup() {
        let error = build_on_memory(&deletion_config()).err().unwrap();

        let message = error.to_string();
        assert!(
            message.contains("engine_next.modules lists namespace_deletion"),
            "{message}"
        );
    }

    #[test]
    fn a_lane_of_no_registered_worker_stops_startup() {
        let mut config = deletion_config();
        config.modules.clear();

        let error = build_on_memory(&config).err().unwrap();

        assert!(
            matches!(
                error,
                EngineNextError::Build(BuildError::UnknownLaneWorker { .. })
            ),
            "{error}"
        );
    }

    #[test]
    fn a_bad_timeout_lane_names_its_field() {
        let mut config = deletion_config();
        config
            .lanes
            .get_mut("namespace.deletion/default")
            .unwrap()
            .on_timeout = Some("bad/lane".to_owned());

        let error = read_engine_next_block(&config).err().unwrap();

        let message = error.to_string();
        assert!(
            message.contains("engine_next.lanes.namespace.deletion/default.on_timeout"),
            "{message}"
        );
    }

    #[test]
    fn a_block_with_no_modules_and_no_lanes_builds() {
        let mut config = deletion_config();
        config.modules.clear();
        config.lanes.clear();

        assert!(build_on_memory(&config).is_ok());
    }

    struct ClosedQueue(Arc<dyn TaskQueue>);

    #[async_trait]
    impl TaskQueue for ClosedQueue {
        async fn publish(&self, message: TaskMessage) -> anyhow::Result<()> {
            self.0.publish(message).await
        }

        async fn pull(&self, lane: &LaneId, max: usize) -> anyhow::Result<Vec<Delivery>> {
            self.0.pull(lane, max).await
        }

        async fn wait_for_ready(&self, lane: &LaneId) {
            self.0.wait_for_ready(lane).await;
        }

        async fn wait_until_closed(&self) -> anyhow::Error {
            anyhow::anyhow!("the task stream is gone")
        }
    }

    fn engine_on(backend: Backend) -> Engine {
        let mut config = deletion_config();
        config.modules.clear();
        config.lanes.clear();
        let setup = read_engine_next_block(&config).unwrap();
        build_engine(&config.modules, setup.engine, backend).unwrap()
    }

    #[tokio::test]
    async fn the_engine_next_trigger_stops_on_shutdown() {
        let trigger = Box::new(EngineNextTrigger::new(engine_on(
            MemoryBackend::default().backend(),
        )));
        let cancel = CancellationToken::new();
        cancel.cancel();

        let stopped = tokio::time::timeout(Duration::from_secs(5), trigger.run(cancel)).await;

        assert!(matches!(stopped, Ok(Ok(()))), "{stopped:?}");
    }

    #[tokio::test]
    async fn the_engine_next_trigger_fails_when_its_task_stream_is_gone() {
        let backend = MemoryBackend::default().backend();
        let closed = Backend {
            queue: Arc::new(ClosedQueue(backend.queue.clone())),
            ..backend
        };
        let trigger = Box::new(EngineNextTrigger::new(engine_on(closed)));

        let stopped = tokio::time::timeout(
            Duration::from_secs(5),
            trigger.run(CancellationToken::new()),
        )
        .await;

        let message = match stopped {
            Ok(Err(error)) => error.to_string(),
            other => format!("{other:?}"),
        };
        assert!(message.contains("the task stream is gone"), "{message}");
    }
}
