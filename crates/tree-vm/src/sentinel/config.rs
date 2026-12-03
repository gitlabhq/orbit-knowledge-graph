use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// Millisecond limits by the budget key a pipeline region names.
    pub budgets: BTreeMap<String, u64>,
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

    pub fn budget(mut self, name: &str, ms: u64) -> Self {
        self.budgets.insert(name.to_string(), ms);
        self
    }
}
