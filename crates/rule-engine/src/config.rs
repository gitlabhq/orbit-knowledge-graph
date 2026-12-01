use std::collections::BTreeMap;

use crate::sentinel::Budget;

/// What an engine may spend: budgets by the names a pipeline gives them, and
/// caps; a budget name without an entry is unbounded, and a cap of 0 is none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub budgets: BTreeMap<String, Budget>,
    pub max_inputs: usize,
    pub max_tree_depth: usize,
    pub max_tree_edges: usize,
    pub max_set_input_bytes: u64,
}

impl Config {
    pub const UNLIMITED: Self = Self {
        budgets: BTreeMap::new(),
        max_inputs: 0,
        max_tree_depth: 0,
        max_tree_edges: 0,
        max_set_input_bytes: 0,
    };

    pub fn budget(&self, name: &str) -> Option<Budget> {
        self.budgets.get(name).copied()
    }

    pub fn with(mut self, name: &str, ms: u64) -> Self {
        self.budgets.insert(name.to_string(), Budget::Millis(ms));
        self
    }

    pub fn with_steps(mut self, name: &str, steps: u64) -> Self {
        self.budgets.insert(name.to_string(), Budget::Steps(steps));
        self
    }
}
