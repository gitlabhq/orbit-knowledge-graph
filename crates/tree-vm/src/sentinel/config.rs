use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// Limits by the budget key a pipeline region names.
    pub budgets: BTreeMap<String, Budget>,
    pub max_inputs: usize,
    pub max_tree_depth: usize,
    pub max_tree_edges: usize,
    pub max_set_input_bytes: u64,
    pub output_memory_bytes: usize,
    pub threads: usize,
    pub stack_bytes: usize,
}

impl Config {
    pub const UNLIMITED: Self = Self {
        budgets: BTreeMap::new(),
        max_inputs: 0,
        max_tree_depth: 0,
        max_tree_edges: 0,
        max_set_input_bytes: 0,
        output_memory_bytes: 256 * 1024 * 1024,
        threads: 0,
        stack_bytes: 8 * 1024 * 1024,
    };

    pub fn budget(mut self, name: &str, ms: u64) -> Self {
        self.budgets.entry(name.to_string()).or_default().ms = Some(ms);
        self
    }

    pub fn step_budget(mut self, name: &str, steps: u64) -> Self {
        self.budgets.entry(name.to_string()).or_default().steps = Some(steps);
        self
    }
}

/// A region's limits: CPU milliseconds, and VM steps, which stop at the same step on every run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Budget {
    pub ms: Option<u64>,
    pub steps: Option<u64>,
}
