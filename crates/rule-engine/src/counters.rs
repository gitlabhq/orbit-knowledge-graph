use std::collections::BTreeMap;

use crate::{Entry, Id};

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
    pub entries: BTreeMap<(String, String), Counts>,
    pub fires: BTreeMap<String, u64>,
}

impl Counters {
    pub fn get(&self, phase: &str, name: &str) -> Counts {
        self.entries
            .get(&(phase.to_string(), name.to_string()))
            .copied()
            .unwrap_or_default()
    }

    pub fn add(&mut self, other: &Counters) {
        for (key, counts) in &other.entries {
            self.entries.entry(key.clone()).or_default().add(counts);
        }
        for (label, fires) in &other.fires {
            *self.fires.entry(label.clone()).or_default() += fires;
        }
    }
}

pub(crate) fn count(counts: &mut Vec<Counts>, id: Id<Entry>, f: impl FnOnce(&mut Counts)) {
    if counts.len() <= id.index() {
        counts.resize(id.index() + 1, Counts::default());
    }
    f(&mut counts[id.index()]);
}
