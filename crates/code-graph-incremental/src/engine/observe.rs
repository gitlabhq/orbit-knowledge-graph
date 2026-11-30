//! The events of the rule VM and the driver, and the observers that take
//! them: the profiler (`CGI_PROFILE`) and the trace (`CGI_TRACE`). A run or
//! a driver span holds an observer only when one is on, so a hook site
//! costs one branch and formats, allocates and times nothing otherwise.

use rustc_hash::FxHashSet;

use super::program::{Cases, Match};
use super::run::Table;
use super::vm::{Stacks, Task};
use super::{Engine, FnId, Key, Kind, Memo, Phase, Vals, profile, trace};
use crate::tree::{Edge, Piece};

macro_rules! events {
    ($($(#[$doc:meta])* fn $name:ident(&mut self $(, $arg:ident: $ty:ty)*);)*) => {
        /// Takes the events of a run or a driver span; each is a no-op by default.
        pub(crate) trait Observer {
            $($(#[$doc])* fn $name(&mut self $(, $arg: $ty)*) { $(let _ = $arg;)* })*
        }

        impl Observer for Vec<Box<dyn Observer + '_>> {
            $(fn $name(&mut self $(, $arg: $ty)*) {
                for o in self.iter_mut() {
                    o.$name($($arg),*);
                }
            })*
        }
    };
}

events! {
    /// The VM starts firing the cases of node `node` in the file `label`.
    fn firing_start(&mut self, label: &str, node: u32);
    fn firing_end(&mut self);
    /// The VM popped `task`, its `steps`th; `stacks` are as before it runs.
    fn step(&mut self, steps: u32, task: &Task<'_>, stacks: &Stacks<'_>);
    /// A call the VM computes, a definition's or a module function's, starts.
    fn open(&mut self, id: FnId);
    fn close(&mut self, id: FnId, reruns: u32);
    /// An inline or effect module function returned `found`.
    fn native(&mut self, id: FnId, kind: Kind, args: &[Vals], found: &Vals);
    /// A call reached a call of the same key still running.
    fn busy(&mut self, key: &Key, partial: &Vals);
    fn hit(&mut self, key: &Key, vals: &Vals, deps: u64, stamp: u64);
    fn stale(&mut self, id: FnId);
    fn miss(&mut self, key: &Key);
    /// A cycle head's value grew, so its body runs again.
    fn rerun(&mut self, key: &Key, found: &Vals);
    fn stored(&mut self, key: &Key, memo: &Memo);
    /// A result dropped because its call wrote the tree.
    fn discarded(&mut self, key: &Key, found: &Vals);
    fn swept(&mut self, id: FnId);
    /// One attempt of a case with a pattern starts; `rule_close` ends it.
    fn rule_open(&mut self, rule: &Match);
    fn rule_close(&mut self, rule: &Match, fired: bool);
    /// Whether case `at` of `list` matched its node.
    fn case(&mut self, cases: &Cases, list: &[u16], at: usize, matched: bool);
    fn guard(&mut self, at: usize, holds: &Vals);
    fn value(&mut self, cases: &Cases, list: &[u16], at: usize, found: &Vals);
    /// A module looked up `key` in declared index `index`.
    fn lookup(&mut self, index: u32, key: u32, found: bool);
    fn emit(&mut self, edge: &Edge);
    /// The run of `phase` over `label` ends with `memo`.
    fn run_end(&mut self, engine: &Engine, phase: &Phase, label: &str, memo: &Table);
    fn phase_start(&mut self);
    fn phase_end(&mut self, phase: &str);
    fn file_start(&mut self);
    /// A phase is done with a file, which has `nodes` nodes after it.
    fn file_end(&mut self, phase: &str, label: &str, nodes: u32);
    fn round_start(&mut self);
    /// Round `at` of a shared phase walked `files` and found `now`, against the last round's `before`.
    fn round_end(&mut self, phase: &str, at: usize, files: usize, now: &FxHashSet<Edge>, before: &FxHashSet<Edge>);
    /// An index piece or family directory starts building.
    fn build_start(&mut self);
    fn piece_end(&mut self, index: &str, piece: &Piece);
    fn family_end(&mut self, index: &str, keys: usize);
}

/// Calls `$event` on the observer in `$at`, if any; the arguments are
/// evaluated only then.
macro_rules! observe {
    ($at:expr, $event:ident($($arg:expr),* $(,)?)) => {
        if let Some(o) = &mut $at {
            o.$event($($arg),*);
        }
    };
}
pub(crate) use observe;

/// The observers that are on for a run of `phase`, or for a driver span
/// when `phase` is `None`.
pub(crate) fn open<'t>(
    engine: &'t Engine,
    phase: Option<&'t Phase>,
) -> Option<Box<dyn Observer + 't>> {
    let mut on: Vec<Box<dyn Observer + 't>> = Vec::new();
    if *profile::ON {
        on.push(Box::<profile::Profile>::default());
    }
    if let Some(phase) = phase.filter(|_| trace::on()) {
        on.push(Box::new(trace::Trace::new(engine, phase)));
    }
    match on.len() {
        0 | 1 => on.pop(),
        _ => Some(Box::new(on)),
    }
}
