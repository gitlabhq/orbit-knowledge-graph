use crate::Counters;
use crate::Row;
use crate::observe::Transition;
use crate::run::reindex::{Round, Step};
use crate::sentinel::{Cut, Killed};
use crate::tree::Tree;

#[derive(Default)]
pub struct Report {
    pub sets: Vec<Vec<Tree>>,
    pub rows: Vec<Row>,
    pub kills: Vec<Killed>,
    pub cuts: Vec<Cut>,
    pub counters: Counters,
    #[cfg(feature = "testkit")]
    pub log: Vec<Transition>,
    #[cfg(feature = "testkit")]
    pub checkpoints: Vec<Step<Round>>,
}

impl Report {
    pub(crate) const KEEPS: bool = cfg!(feature = "testkit");

    pub(crate) fn add(&mut self, mut other: Report) {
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
