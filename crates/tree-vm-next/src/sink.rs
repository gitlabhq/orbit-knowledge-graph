use crossbeam_channel::{Receiver, Sender, unbounded};

use crate::base::symbols::Sym;

#[derive(Clone, Debug)]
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
        rows: Vec<(Sym, u8, u64, u64)>,
    },
    ItemCut {
        phase: String,
        item: String,
        reason: &'static str,
        ms: u64,
    },
    TableFlushed {
        table: String,
    },
    Halted {
        completed_phase: usize,
        aborted: bool,
    },
}

#[derive(Clone, Default)]
pub struct Signals {
    tx: Option<Sender<Event>>,
}

impl Signals {
    pub fn noop() -> Self {
        Self { tx: None }
    }

    pub fn channel() -> (Self, Receiver<Event>) {
        let (tx, rx) = unbounded();
        (Self { tx: Some(tx) }, rx)
    }

    pub fn is_noop(&self) -> bool {
        self.tx.is_none()
    }

    pub fn send(&self, event: Event) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(event);
        }
    }
}
