use std::collections::BTreeMap;

use crate::base::id::Id;
use crate::program::host::Entry;

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct Counts {
    pub calls: u64,
    pub hits: u64,
    pub misses: u64,
    pub cycles: u64,
}

impl Counts {
    fn add(&mut self, other: &Counts) {
        self.calls += other.calls;
        self.hits += other.hits;
        self.misses += other.misses;
        self.cycles += other.cycles;
    }
}

#[derive(
    Clone, Debug, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct Counters {
    pub entries: BTreeMap<(String, String, String), Counts>,
}

impl Counters {
    pub fn get(&self, tree: Option<&str>, phase: &str, names: &[String]) -> Counts {
        let mut sum = Counts::default();
        for ((t, p, n), counts) in &self.entries {
            if p == phase && names.contains(n) && tree.is_none_or(|tree| tree == t) {
                sum.add(counts);
            }
        }
        sum
    }

    /// Adds one function's counts on one tree under a node.
    pub fn add(&mut self, tree: &str, node: &str, function: &str, counts: &Counts) {
        let key = (tree.to_string(), node.to_string(), function.to_string());
        self.entries.entry(key).or_default().add(counts);
    }
}

pub(crate) fn count(counts: &mut Vec<Counts>, id: Id<Entry>, f: impl FnOnce(&mut Counts)) {
    if counts.len() <= id.index() {
        counts.resize(id.index() + 1, Counts::default());
    }
    f(&mut counts[id.index()]);
}
