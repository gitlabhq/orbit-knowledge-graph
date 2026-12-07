use std::collections::BTreeMap;

use crate::base::id::Id;
use crate::plan::Plan;
use crate::program::expr::Lambda;
use crate::program::host::{Entry, Registry, Static};
use crate::program::{DataSpec, Match, Reasons, Roles};
use crate::sentinel::config::Config;
use crate::tree::symbols::{Declared, Symbols, TreeSet};
use crate::tree::value::Vals;

pub struct Image {
    pub(crate) symbols: Symbols,
    pub config: Config,
    pub(crate) plan: Plan,
    pub(crate) runtime: Runtime,
}

/// What the rules bind outside the plan graph: natives, data per rule set, roles, guards.
pub(crate) struct Runtime {
    pub(crate) registry: Registry,
    pub(crate) data: Vec<Vec<Vals>>,
    pub(crate) sets: Vec<Vec<crate::pattern::DataSet>>,
    pub(crate) enclosing: Vec<u16>,
    pub(crate) roles: Vec<Roles>,
    /// Each rule set's redefinitions of shared definitions.
    pub(crate) overrides: Vec<std::collections::HashMap<Id<Entry>, Id<Entry>>>,
    pub(crate) mount: u16,
    pub(crate) guards: Option<(Id<TreeSet>, Vec<Vec<Match>>)>,
    pub(crate) declared: Declared,
    /// Each rule set's data, which a whole set's frontend loads its settings from.
    pub(crate) settings: Vec<BTreeMap<String, DataSpec>>,
    pub(crate) failures: Reasons,
    pub(crate) regexes: Vec<regex::Regex>,
    pub(crate) lambdas: Vec<Lambda>,
    pub(crate) sites: Vec<Box<[Static]>>,
}

impl Runtime {
    pub(crate) fn dispatch(&self, rules: usize, id: Id<Entry>) -> Id<Entry> {
        (self.overrides.get(rules))
            .and_then(|m| m.get(&id))
            .copied()
            .unwrap_or(id)
    }
}
