use std::collections::BTreeMap;

pub use crossbeam_channel::Receiver;
use crossbeam_channel::{Sender, unbounded};
use serde::Serialize;

pub use crate::base::CacheSnapshot;
use crate::sst::SstOp;

#[derive(Clone, Debug, Serialize)]
pub struct MemorySnapshot {
    pub caches: BTreeMap<&'static str, usize>,
    pub memtable_bytes: usize,
    pub sst_levels: BTreeMap<String, usize>,
    pub rel_versions: usize,
    pub rel_edge_vers: usize,
    pub rel_lookups: usize,
    pub live_edges: usize,
    pub trees: usize,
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
    Lap {
        phase: String,
        lap: usize,
        stale: usize,
        flips: usize,
        ns: u64,
    },
    EvalSummary {
        phase: String,
        rows: Vec<(String, u8, u64, u64)>,
    },
    PhaseProfile {
        phase: String,
        natives: Vec<(String, u64, u64)>,
        caches: Vec<CacheSnapshot>,
        slow_items: Vec<(String, u64)>,
        call_stacks: Vec<(String, u64, u64)>,
    },
    ItemCut {
        phase: String,
        item: String,
        reason: &'static str,
        ms: u64,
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

    pub fn is_noop(&self) -> bool {
        self.tx.is_none()
    }

    pub fn is_profiling(&self) -> bool {
        self.tx.as_ref().is_some_and(|(_, p)| *p)
    }

    pub fn send(&self, event: Event) {
        if let Some((tx, _)) = &self.tx {
            let _ = tx.send(event);
        }
    }
}
