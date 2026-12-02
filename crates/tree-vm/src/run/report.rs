use std::time::Duration;

use crate::observe::Transition;
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::run::reindex::{Round, Step};
use crate::sentinel::{Cut, Killed};

#[derive(Default)]
pub struct Report {
    pub changed: Vec<String>,
    pub removed: Vec<String>,
    pub inputs: Vec<Parsed>,
    pub unread: Vec<String>,
    pub rows: Vec<Row>,
    pub kills: Vec<Killed>,
    pub cuts: Vec<Cut>,
    pub counters: Counters,
    #[cfg(feature = "testkit")]
    pub log: Vec<Transition>,
    #[cfg(feature = "testkit")]
    pub checkpoints: Vec<Step<Round>>,
}

pub struct Parsed {
    pub label: String,
    pub bytes: u64,
    pub elapsed: Duration,
}

impl Report {
    pub(crate) const KEEPS: bool = cfg!(feature = "testkit");

    pub(crate) fn add(&mut self, mut other: Report) {
        self.changed.append(&mut other.changed);
        self.removed.append(&mut other.removed);
        self.inputs.append(&mut other.inputs);
        self.unread.append(&mut other.unread);
        self.rows.append(&mut other.rows);
        self.kills.append(&mut other.kills);
        self.cuts.append(&mut other.cuts);
        self.counters.add(&other.counters);
        #[cfg(feature = "testkit")]
        {
            self.log.append(&mut other.log);
            self.checkpoints.append(&mut other.checkpoints);
        }
    }

    #[cfg_attr(
        not(feature = "testkit"),
        expect(unused_variables, reason = "the log is a testkit field")
    )]
    pub(crate) fn log(&mut self, log: Vec<Transition>) {
        #[cfg(feature = "testkit")]
        self.log.extend(log);
    }

    #[cfg_attr(
        not(feature = "testkit"),
        expect(unused_variables, reason = "checkpoints are a testkit field")
    )]
    pub(crate) fn keep(&mut self, step: Step<Round>) {
        #[cfg(feature = "testkit")]
        self.checkpoints.push(step);
    }
}
