use std::collections::BTreeMap;

pub use crossbeam_channel::Receiver;
use crossbeam_channel::{Sender, unbounded};
use serde::Serialize;

pub use crate::sst::CacheSnapshot;
use crate::sst::{SstOp, TableStats};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
pub enum Outcome {
    Hit = 0,
    Miss = 1,
    Cycle = 2,
    Gated = 3,
}

impl Outcome {
    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Cycle => "cycle",
            Self::Gated => "gated",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct MemorySnapshot {
    pub caches: BTreeMap<&'static str, usize>,
    pub hot_by_type: BTreeMap<&'static str, usize>,
    pub memtable_bytes: usize,
    pub sst_trailer_bytes: usize,
    pub rel_bytes: usize,
    pub session_meta_bytes: usize,
    pub peak_wave_bytes: usize,
    pub sst_levels: BTreeMap<String, usize>,
    pub tables: Vec<TableStats>,
    pub rel_versions: usize,
    pub rel_edge_vers: usize,
    pub live_edges: usize,
    pub trees: usize,
}

impl MemorySnapshot {
    pub fn accounted_bytes(&self) -> usize {
        self.caches.values().sum::<usize>()
            + self.memtable_bytes
            + self.sst_trailer_bytes
            + self.rel_bytes
            + self.session_meta_bytes
            + self.peak_wave_bytes
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum Event {
    PhaseEnd {
        phase: String,
        mode: &'static str,
        items: usize,
        laps: usize,
        edges: usize,
        memos: usize,
        hits: u64,
        misses: u64,
        cycles: u64,
        ns: u64,
        eval_ns: u64,
        apply_ns: u64,
        flush_ns: u64,
        commit_ns: u64,
    },
    Call {
        phase: String,
        func: String,
        stack: String,
        outcome: Outcome,
        calls: u64,
        ns: u64,
    },
    Leaf {
        phase: String,
        native: String,
        stack: String,
        calls: u64,
        ns: u64,
    },
    Item {
        phase: String,
        item: String,
        reason: &'static str,
        ns: u64,
    },
    Cache {
        phase: String,
        snap: CacheSnapshot,
    },
    Table {
        phase: String,
        stats: TableStats,
    },
    Memory {
        phase: String,
        snap: MemorySnapshot,
    },
    SstOp(SstOp),
    Halted {
        completed_phase: usize,
        aborted: bool,
    },
}

#[derive(Clone, Default)]
pub struct Signals {
    tx: Option<(Sender<Event>, bool)>,
}

impl Signals {
    pub fn noop() -> Self {
        Self::default()
    }

    fn open(profiling: bool) -> (Self, Receiver<Event>) {
        let (tx, rx) = unbounded();
        (
            Self {
                tx: Some((tx, profiling)),
            },
            rx,
        )
    }

    pub fn channel() -> (Self, Receiver<Event>) {
        Self::open(false)
    }

    pub fn profiling() -> (Self, Receiver<Event>) {
        Self::open(true)
    }

    #[inline]
    pub fn is_profiling(&self) -> bool {
        self.tx.as_ref().is_some_and(|(_, p)| *p)
    }

    #[inline]
    pub fn send(&self, event: Event) {
        if let Some((tx, _)) = &self.tx {
            let _ = tx.send(event);
        }
    }
}
