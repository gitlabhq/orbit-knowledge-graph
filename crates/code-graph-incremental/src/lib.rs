#![deny(unsafe_code)]

pub mod backend;
pub mod config;
pub mod error;
pub mod frontend;
pub mod language;
pub mod modules;
pub mod profile;

use std::io;
use std::path::Path;
use std::sync::LazyLock;

use rustc_hash::FxHashMap;
use tree_vm_next::{BoundPlan, Config, MemoryBudget, Sym};
use tree_vm_utils::{CompiledVariants, load_plan};

pub use backend::tables::{Envelope, Scalar, export};
pub use error::Error;
pub use language::Language;
pub use tree_vm_next::{Fingerprint, Session};

pub struct CompiledPlan {
    pub plan: BoundPlan,
    pub variants: CompiledVariants,
    pub settings: Vec<FxHashMap<String, Vec<Vec<String>>>>,
    pub sets: FxHashMap<String, Sym>,
}

static COMPILED_PLAN: LazyLock<Result<CompiledPlan, String>> = LazyLock::new(|| {
    let pipeline = config::source("config/pipeline.yaml", config::PIPELINE);
    let modules: Vec<_> = config::modules()
        .iter()
        .map(|&(p, t)| (p.to_owned(), t.to_owned()))
        .collect();
    let scopes: Vec<_> = Language::all()
        .map(|lang| {
            let sees = if lang.sees_all() {
                Language::all().map(|m| m.name().to_owned()).collect()
            } else {
                lang.group_members()
                    .into_iter()
                    .map(|m| m.name().to_owned())
                    .collect()
            };
            (lang.name().to_owned(), sees)
        })
        .collect();
    let loaded = load_plan(pipeline, &modules, &scopes)?;
    Ok(CompiledPlan {
        plan: modules::bind_all(loaded.program),
        variants: loaded.variants,
        settings: loaded.settings,
        sets: loaded.sets,
    })
});

pub fn plan() -> Result<&'static CompiledPlan, Error> {
    COMPILED_PLAN
        .as_ref()
        .map_err(|msg| Error::Load(msg.clone()))
}

impl CompiledPlan {
    pub fn program_hash(&self) -> u64 {
        self.plan.program.program_hash_u64()
    }

    pub fn scope_idx(&self, name: &str) -> Option<usize> {
        self.plan.program.scope_names.iter().position(|s| s == name)
    }

    pub fn setting(&self, set_name: &str, key: &str) -> Vec<Vec<String>> {
        let scopes = match set_name.strip_prefix("project.") {
            Some(group) => language::members(group),
            None => vec![set_name],
        };
        scopes
            .into_iter()
            .filter_map(|name| self.scope_idx(name))
            .filter_map(|sc| self.settings[sc].get(key))
            .flatten()
            .cloned()
            .collect()
    }

    pub fn new_session(&self, cfg: Config) -> Session {
        let mut session = Session::new(
            self.plan.program.bits.clone(),
            &self.plan.program.long_strings,
        );
        session.set_scope_groups(&self.plan.program);
        session.cfg = cfg;
        session
    }

    pub fn open_session(
        &self,
        dir: &Path,
        cfg: Config,
        budget: MemoryBudget,
    ) -> io::Result<Session> {
        let mut session = Session::open_or_create(
            dir,
            self.plan.program.bits.clone(),
            &self.plan.program.long_strings,
            self.program_hash(),
            budget,
        )?;
        session.set_scope_groups(&self.plan.program);
        session.cfg = cfg;
        Ok(session)
    }
}
