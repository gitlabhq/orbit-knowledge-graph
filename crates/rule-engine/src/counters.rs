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
    pub entries: Vec<Counts>,
    pub fires: BTreeMap<String, u64>,
}

impl Counters {
    pub fn get(&self, id: Id<Entry>) -> Counts {
        self.entries.get(id.index()).copied().unwrap_or_default()
    }

    pub fn add(&mut self, other: &Counters) {
        if self.entries.len() < other.entries.len() {
            self.entries.resize(other.entries.len(), Counts::default());
        }
        for (mine, theirs) in self.entries.iter_mut().zip(&other.entries) {
            mine.add(theirs);
        }
        for (label, fires) in &other.fires {
            *self.fires.entry(label.clone()).or_default() += fires;
        }
    }

    pub(crate) fn count(&mut self, id: Id<Entry>, f: impl FnOnce(&mut Counts)) {
        if self.entries.len() <= id.index() {
            self.entries.resize(id.index() + 1, Counts::default());
        }
        f(&mut self.entries[id.index()]);
    }
}
