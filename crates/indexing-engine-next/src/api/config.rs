use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use serde::{Deserialize, Deserializer};

use super::lane::{Lane, LaneId};

const DEFAULT_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);
pub const MAX_TASK_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub const MAX_LANE_AGE: Duration = Duration::from_secs(MAX_TASK_AGE.as_secs() / 2);

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    #[serde(default)]
    pub lanes: BTreeMap<LaneId, LaneConfig>,
    #[serde(default)]
    pub pools: BTreeMap<String, PoolConfig>,
    #[serde(default)]
    pub planner: bool,
    #[serde(default)]
    pub timers: BTreeMap<String, TimerConfig>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimerConfig {
    pub every: NonZeroDuration,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LaneConfig {
    pub slots: NonZeroU32,
    #[serde(deserialize_with = "parse_duration")]
    pub timeout: Duration,
    #[serde(default = "default_max_age", deserialize_with = "parse_duration")]
    pub max_age: Duration,
    #[serde(default)]
    pub on_timeout: Option<Lane>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum PoolConfig {
    Local(NonZeroU32),
    Cluster(ClusterPoolConfig),
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterPoolConfig {
    #[serde(deserialize_with = "expect_true")]
    pub cluster: bool,
    pub per_key: NonZeroU32,
    pub unknown_key: NonZeroU32,
    #[serde(deserialize_with = "parse_duration")]
    pub max_wait: Duration,
}

impl ClusterPoolConfig {
    pub fn limit_for(&self, key: Option<&str>) -> u32 {
        match key {
            Some(_) => self.per_key.get(),
            None => self.unknown_key.get(),
        }
    }
}

impl EngineConfig {
    pub fn with_lane(mut self, lane: LaneId, config: LaneConfig) -> Self {
        self.lanes.insert(lane, config);
        self
    }

    pub fn with_timer(mut self, timer: impl Into<String>, config: TimerConfig) -> Self {
        self.timers.insert(timer.into(), config);
        self
    }

    pub fn with_pool(mut self, pool: impl Into<String>, config: PoolConfig) -> Self {
        self.pools.insert(pool.into(), config);
        self
    }
}

impl LaneConfig {
    pub fn new(slots: NonZeroU32, timeout: Duration) -> Self {
        Self {
            slots,
            timeout,
            max_age: DEFAULT_MAX_AGE,
            on_timeout: None,
        }
    }

    pub fn on_timeout(mut self, lane: Lane) -> Self {
        self.on_timeout = Some(lane);
        self
    }

    pub fn max_age(mut self, max_age: Duration) -> Self {
        self.max_age = max_age;
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NonZeroDuration(Duration);

impl NonZeroDuration {
    pub const fn from_secs(secs: u64) -> Self {
        assert!(secs > 0, "a non-zero duration must be above zero");
        Self(Duration::from_secs(secs))
    }

    pub const fn from_millis(millis: u64) -> Self {
        assert!(millis > 0, "a non-zero duration must be above zero");
        Self(Duration::from_millis(millis))
    }

    pub fn new(duration: Duration) -> Option<Self> {
        (!duration.is_zero()).then_some(Self(duration))
    }

    pub fn get(self) -> Duration {
        self.0
    }
}

impl<'de> Deserialize<'de> for NonZeroDuration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let duration = parse_duration(deserializer)?;
        Self::new(duration)
            .ok_or_else(|| serde::de::Error::custom("the duration must be above zero"))
    }
}

fn default_max_age() -> Duration {
    DEFAULT_MAX_AGE
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidDuration {
    #[error("duration {0:?} has no unit")]
    NoUnit(String),
    #[error("duration {0:?} has no amount")]
    NoAmount(String),
    #[error("duration {0:?} must end in ms, s, m, h or d")]
    UnknownUnit(String),
    #[error("duration {0:?} is too long")]
    TooLong(String),
}

pub fn read_duration(text: &str) -> Result<Duration, InvalidDuration> {
    let unit_start = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| InvalidDuration::NoUnit(text.to_owned()))?;
    let (amount, unit) = text.split_at(unit_start);
    let amount: u64 = amount
        .parse()
        .map_err(|_| InvalidDuration::NoAmount(text.to_owned()))?;
    let seconds_per_unit = match unit {
        "ms" => return Ok(Duration::from_millis(amount)),
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        _ => return Err(InvalidDuration::UnknownUnit(text.to_owned())),
    };
    let seconds = amount
        .checked_mul(seconds_per_unit)
        .ok_or_else(|| InvalidDuration::TooLong(text.to_owned()))?;
    Ok(Duration::from_secs(seconds))
}

fn parse_duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(deserializer)?;
    read_duration(&text).map_err(serde::de::Error::custom)
}

fn expect_true<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    let value = bool::deserialize(deserializer)?;
    if !value {
        return Err(serde::de::Error::custom("cluster must be true"));
    }
    Ok(true)
}

pub(crate) fn format_duration(duration: Duration) -> String {
    const UNITS: [(u64, &str); 4] = [(24 * 60 * 60, "d"), (60 * 60, "h"), (60, "m"), (1, "s")];
    if duration.subsec_millis() != 0 {
        return format!("{}ms", duration.as_millis());
    }
    let mut left = duration.as_secs();
    let mut text = String::new();
    for (size, unit) in UNITS {
        if left >= size {
            text.push_str(&format!("{}{unit}", left / size));
            left %= size;
        }
    }
    if text.is_empty() {
        text.push_str("0s");
    }
    text
}
