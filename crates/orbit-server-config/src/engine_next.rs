use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::engine::IndexerModule;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EngineNextConfiguration {
    pub modules: Vec<IndexerModule>,
    pub planner: bool,
    pub timers: BTreeMap<String, EngineNextTimer>,
    pub lanes: BTreeMap<String, EngineNextLane>,
    pub nats: EngineNextNats,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EngineNextTimer {
    pub every: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EngineNextLane {
    pub slots: u32,
    pub timeout: String,
    pub max_age: Option<String>,
    pub on_timeout: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EngineNextNats {
    pub replicas: Option<u32>,
    pub ack_wait: Option<String>,
    pub idle_poll: Option<String>,
    pub fetch_expires: Option<String>,
    pub stream_check: Option<String>,
}

impl EngineNextConfiguration {
    pub fn owns(&self, module: IndexerModule) -> bool {
        self.modules.contains(&module)
    }
}
