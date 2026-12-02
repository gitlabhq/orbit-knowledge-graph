use crate::base::id::Id;
use crate::program::host::Entry;
use crate::program::{Phase, Pipeline};
use crate::sentinel::config::Config;
use crate::tree::symbols::{Declared, Symbols};

pub struct Image {
    pub(crate) symbols: Symbols,
    pub(crate) declared: Declared,
    pub config: Config,
    pub(crate) pipeline: Pipeline,
    pub(crate) whole_rules: usize,
    pub program_hash: u64,
}

impl Image {
    pub(crate) fn fn_name(&self, phase: &Phase, id: Id<Entry>) -> String {
        let registry = &self.pipeline.registry;
        match registry.def_of(id) {
            Some(def) => phase.defs[def].name.to_string(),
            None => {
                let f = registry.function(id);
                format!("{}.{}", registry.module(f.slot).name, f.name)
            }
        }
    }
}
