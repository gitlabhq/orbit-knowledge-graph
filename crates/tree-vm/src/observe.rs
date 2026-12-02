use super::image::Image;
use super::program::{Cases, Match};
use super::sentinel::Killed;
use super::{Entry, Id, Key, Kind, Memo, Phase, Vals};
use crate::tree::Edge;

pub(crate) trait Observer: Sync {
    fn on(&self, e: Event<'_>) {
        let _ = e;
    }
}

impl Observer for () {}

impl<A: Observer, B: Observer> Observer for (A, B) {
    fn on(&self, e: Event<'_>) {
        self.0.on(e);
        self.1.on(e);
    }
}

#[cfg(not(feature = "profile"))]
pub(crate) type Active = ();
#[cfg(feature = "profile")]
pub(crate) type Active = (super::profile::Profile, super::trace::Trace);

#[cfg(not(feature = "profile"))]
pub(crate) fn active(group: &'static str) -> Active {
    let _ = group;
}

#[cfg(feature = "profile")]
pub(crate) fn active(group: &'static str) -> Active {
    (
        super::profile::Profile::new(group),
        super::trace::Trace::from_env(),
    )
}

#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) struct Site<'a> {
    pub image: &'a Image,
    pub phase: &'a Phase,
}

#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads events")
)]
pub(crate) enum Event<'a> {
    RunStart,
    RunEnd {
        site: Site<'a>,
        label: &'a str,
    },
    FiringStart {
        site: Site<'a>,
        label: &'a str,
        node: crate::Id<crate::tree::Node>,
    },
    FiringEnd,
    Open(Id<Entry>),
    Close(Id<Entry>),
    Native {
        site: Site<'a>,
        id: Id<Entry>,
        kind: Kind,
        args: &'a [Vals],
        found: &'a Vals,
    },
    Busy {
        site: Site<'a>,
        key: &'a Key,
        partial: &'a Vals,
    },
    Hit {
        site: Site<'a>,
        key: &'a Key,
        vals: &'a Vals,
        deps: u64,
        stamp: u64,
    },
    Miss {
        site: Site<'a>,
        key: &'a Key,
    },
    Rerun {
        site: Site<'a>,
        key: &'a Key,
        found: &'a Vals,
    },
    Capped {
        site: Site<'a>,
        key: &'a Key,
    },
    Stored {
        site: Site<'a>,
        key: &'a Key,
        memo: &'a Memo,
    },
    Discarded {
        site: Site<'a>,
        key: &'a Key,
        found: &'a Vals,
    },
    RuleOpen(&'a Match),
    RuleClose {
        rule: &'a Match,
        fired: bool,
    },
    Case {
        cases: &'a Cases,
        list: &'a [u16],
        at: usize,
        matched: bool,
    },
    Guard {
        at: usize,
        holds: &'a Vals,
    },
    Value {
        cases: &'a Cases,
        list: &'a [u16],
        at: usize,
        found: &'a Vals,
    },
    Select {
        index: crate::Id<crate::expr::IndexSpec>,
        scanned: u32,
        matched: u32,
    },
    Emit(&'a Edge),
    Transition(&'a crate::machine::Transition),
    Checkpoint(crate::machine::Mark<'a>),
    TreeStart {
        phase: &'a str,
        label: &'a str,
    },
    TreeEnd,
    Killed(&'a Killed),
}
