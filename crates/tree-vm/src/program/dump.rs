use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter, Result};

use crate::program::{Cases, Phase, Pipeline};

impl Debug for Cases {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Cases")
            .field("items", &self.items)
            .field("groups", &self.groups)
            .field("width", &self.width)
            .field("stops", &self.stops)
            .field("by_kind", &self.by_kind.iter().collect::<BTreeMap<_, _>>())
            .field("any", &self.any)
            .field("binds_kinds", &self.binds_kinds)
            .finish()
    }
}

impl Debug for Phase {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let shadows: Vec<BTreeMap<_, _>> =
            self.shadows.iter().map(|s| s.iter().collect()).collect();
        f.debug_struct("Phase")
            .field("name", &self.name)
            .field("label", &self.label)
            .field("budget", &self.budget)
            .field("walks", &self.walks)
            .field("reads", &self.reads)
            .field("input", &self.input)
            .field("until_stable", &self.until_stable)
            .field("declared_builds", &self.declared_builds)
            .field("modules", &self.modules)
            .field("data", &self.data)
            .field("defs", &self.defs)
            .field("deps", &self.deps)
            .field("shadows", &shadows)
            .field("enclosing", &self.enclosing)
            .field("roles", &self.roles)
            .field("indexers", &self.indexers)
            .field("passes", &self.passes)
            .field("by_lang", &self.by_lang)
            .field("mounted_by_lang", &self.mounted_by_lang)
            .finish()
    }
}

impl Debug for Pipeline {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let functions: Vec<_> = (0..self.registry.table.len())
            .map(|at| {
                let id = crate::base::id::Id::new(at as u32);
                format!(
                    "{}.{}",
                    self.registry.module_of(id),
                    self.registry.function(id).name
                )
            })
            .collect();
        f.debug_struct("Pipeline")
            .field("functions", &functions)
            .field("phases", &self.phases)
            .field("groups", &self.groups)
            .field("index_count", &self.index_count)
            .field("rows", &self.rows)
            .field("settings", &self.settings)
            .field("hooks", &self.hooks)
            .field("mount", &self.mount)
            .field("parse", &self.parse)
            .field("stubs", &self.stubs)
            .finish()
    }
}

#[cfg(feature = "testkit")]
impl crate::run::Engine {
    pub fn ir_dump(&self) -> String {
        format!("{:#?}", self.image.pipeline)
    }
}
