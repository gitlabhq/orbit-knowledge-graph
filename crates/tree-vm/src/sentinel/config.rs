use std::collections::BTreeMap;

use crate::sentinel::Budget;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub budgets: BTreeMap<String, Budget>,
    pub max_inputs: usize,
    pub max_tree_depth: usize,
    pub max_tree_edges: usize,
    pub max_set_input_bytes: u64,
    pub log: bool,
    pub checkpoints: Keep,
    #[cfg(feature = "profile")]
    pub observe: Option<std::sync::Arc<crate::observe::Tsv>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Keep {
    #[default]
    None,
    Every,
    At(Vec<Position>),
}

#[derive(Clone, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Position {
    pub group: String,
    pub pass: usize,
}

impl Keep {
    pub fn keeps(&self, at: &Position) -> bool {
        match self {
            Keep::None => false,
            Keep::Every => true,
            Keep::At(positions) => positions.contains(at),
        }
    }
}

impl Config {
    pub const UNLIMITED: Self = Self {
        budgets: BTreeMap::new(),
        max_inputs: 0,
        max_tree_depth: 0,
        max_tree_edges: 0,
        max_set_input_bytes: 0,
        log: false,
        checkpoints: Keep::None,
        #[cfg(feature = "profile")]
        observe: None,
    };

    pub fn with(mut self, name: &str, ms: u64) -> Self {
        self.budgets.insert(name.to_string(), Budget::Millis(ms));
        self
    }

    pub fn with_steps(mut self, name: &str, steps: u64) -> Self {
        self.budgets.insert(name.to_string(), Budget::Steps(steps));
        self
    }

    pub fn keep_every(mut self) -> Self {
        self.checkpoints = Keep::Every;
        self
    }

    pub fn keep_at(mut self, group: &str, pass: usize) -> Self {
        let at = Position {
            group: group.to_string(),
            pass,
        };
        match &mut self.checkpoints {
            Keep::At(positions) => positions.push(at),
            keep => *keep = Keep::At(vec![at]),
        }
        self
    }
}
