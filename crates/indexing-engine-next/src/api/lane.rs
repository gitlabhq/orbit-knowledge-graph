use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Lane(Cow<'static, str>);

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "String")]
pub struct LaneId {
    worker: String,
    lane: Lane,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the lane {0:?} must be lowercase letters, digits or _")]
pub struct InvalidLane(String);

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the lane {0:?} must look like <worker>/<lane>, with no dot in the lane")]
pub struct InvalidLaneId(String);

impl Lane {
    pub const DEFAULT: Lane = Lane::new("default");
    pub const BACKFILL: Lane = Lane::new("backfill");

    pub const fn new(name: &'static str) -> Self {
        assert!(
            is_valid_part(name),
            "a lane name is one part of lowercase letters, digits or _"
        );
        Self(Cow::Borrowed(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl LaneId {
    pub fn new(worker: impl Into<String>, lane: Lane) -> Self {
        Self {
            worker: worker.into(),
            lane,
        }
    }

    pub fn worker(&self) -> &str {
        &self.worker
    }

    pub fn lane(&self) -> &Lane {
        &self.lane
    }
}

impl fmt::Display for Lane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for LaneId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.worker, self.lane)
    }
}

impl FromStr for Lane {
    type Err = InvalidLane;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        if !is_valid_part(name) {
            return Err(InvalidLane(name.to_owned()));
        }
        Ok(Self(Cow::Owned(name.to_owned())))
    }
}

impl TryFrom<String> for Lane {
    type Error = InvalidLane;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        name.parse()
    }
}

impl FromStr for LaneId {
    type Err = InvalidLaneId;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        let invalid = || InvalidLaneId(id.to_owned());
        let (worker, lane) = id.split_once('/').ok_or_else(invalid)?;
        if !is_valid_name(worker) {
            return Err(invalid());
        }
        let lane = lane.parse().map_err(|_| invalid())?;
        Ok(Self::new(worker, lane))
    }
}

impl TryFrom<String> for LaneId {
    type Error = InvalidLaneId;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        id.parse()
    }
}

pub(crate) fn is_valid_name(name: &str) -> bool {
    name.split('.').all(is_valid_part)
}

const fn is_valid_part(part: &str) -> bool {
    let bytes = part.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        let allowed = byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_';
        if !allowed {
            return false;
        }
        index += 1;
    }
    !bytes.is_empty()
}
