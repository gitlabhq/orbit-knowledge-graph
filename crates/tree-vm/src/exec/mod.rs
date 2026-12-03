mod cases;
mod edit;
pub(crate) mod index;
mod memo;
mod run;
mod saved;
pub(crate) mod session;
pub(crate) mod step;
pub(crate) mod store;

use std::sync::Arc;

use crate::base::error::Error;
use crate::exec::session::Fingerprint;
use crate::exec::store::Dirt;
use crate::observe::{Event, Observed, Observer};
use crate::program::DataSpec;
use crate::program::counters::Counters;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::program::load::{PipelineSource, Routes};
use crate::program::out::Row;
use crate::sentinel::config::Config;
use crate::sentinel::{Meter, Stop};
use crate::tree::symbols::{Symbols, Vocab};
use crate::tree::{Tree, TreeBuilder};
use crate::vm::cx::{Hooks, Module, register};

/// One input as the client hands it over: an opaque name, the grammar it parses with, and the whole sets that read its content.
#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub name: &'a str,
    pub grammar: Option<&'a str>,
    pub sets: &'a [&'a str],
    pub print: Fingerprint,
    pub bytes: u64,
    pub content: Content<'a>,
}

#[derive(Clone, Copy)]
pub enum Content<'a> {
    Text(&'a str),
    /// Not passed: a READ node fetches it through the source when a node needs it.
    Unread,
    /// The client chose not to build it, for this YAML-declared reason.
    Skipped(&'a str),
}

impl<'a> Content<'a> {
    pub fn text(self) -> Option<&'a str> {
        match self {
            Content::Text(text) => Some(text),
            _ => None,
        }
    }
}

/// Where READ fetches an input's content by name.
pub trait Source: Sync {
    fn read(&self, name: &str) -> Option<Vec<u8>>;
}

impl<F: Fn(&str) -> Option<Vec<u8>> + Sync> Source for F {
    fn read(&self, name: &str) -> Option<Vec<u8>> {
        self(name)
    }
}

pub struct Scope {
    pub name: Option<&'static str>,
    pub reads: bool,
}

pub trait Frontend: Send + Sync {
    fn scopes(&self) -> Vec<Scope>;

    fn sets(&self) -> Vec<&'static str> {
        Vec::new()
    }

    fn load(
        &mut self,
        _set: &str,
        _setting: &dyn Fn(&str) -> Vec<Vec<String>>,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Builds one tree: an input's or a mount's grammar from one input, or a whole set's from its members.
    fn build(
        &self,
        grammar: &str,
        inputs: &[Input<'_>],
        vocab: Vocab<'_>,
        config: &Config,
        limits: &Meter,
    ) -> Result<(TreeBuilder, Option<Stop>), Stop>;
}

pub struct Engine {
    pub(crate) routes: Routes,
    pub(crate) scopes: Vec<Option<&'static str>>,
    pub(crate) sets: Vec<Option<&'static str>>,
    pub(crate) image: Image,
    pub(crate) hooks: Vec<Hooks>,
    /// What a tag write and a structural write dirty.
    pub(crate) dirts: (Dirt, Dirt),
    pub(crate) observer: Observed,
    pub(crate) frontend: Box<dyn Frontend>,
    /// Keys a saved session to the rules and scopes that built it.
    pub(crate) program: u64,
}

pub struct EngineBuilder {
    frontend: Option<Box<dyn Frontend>>,
    rules: Option<PipelineSource>,
    modules: Vec<(Registration, Hooks)>,
    config: Config,
    observer: Arc<dyn Observer>,
}

impl EngineBuilder {
    pub fn frontend(mut self, frontend: impl Frontend + 'static) -> Self {
        self.frontend = Some(Box::new(frontend));
        self
    }

    pub fn rules(
        mut self,
        pipeline: &'static str,
        modules: &'static [(&'static str, &'static str)],
    ) -> Self {
        self.rules = Some(PipelineSource { pipeline, modules });
        self
    }

    pub fn module<M: Module>(mut self) -> Self {
        self.modules.push(register::<M>());
        self
    }

    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    pub fn observer(mut self, observer: Arc<dyn Observer>) -> Self {
        self.observer = observer;
        self
    }

    pub fn build(self) -> Result<Engine, Error> {
        let source = self
            .rules
            .ok_or_else(|| Error::new("needs_rules", "an engine needs rules"))?;
        let mut frontend = self
            .frontend
            .ok_or_else(|| Error::new("needs_frontend", "an engine needs a frontend"))?;
        let scopes: Vec<(Option<&'static str>, bool)> = frontend
            .scopes()
            .iter()
            .map(|s| (s.name, s.reads))
            .collect();
        if scopes.is_empty() {
            return Err(Error::new(
                "needs_per_input_source",
                "an engine needs a per-input source",
            ));
        }
        let group = scopes.iter().find_map(|(scope, _)| *scope).unwrap_or("");
        let program = program_hash(&source, &scopes);
        let (modules, hooks): (Vec<_>, Vec<_>) = self.modules.into_iter().unzip();
        let (image, routes) =
            crate::program::load::load(Symbols::default(), &source, &scopes, modules, self.config)?;
        let declared = &image.plan.declared;
        let mut sets: Vec<Option<&'static str>> = vec![None; declared.tree_sets.len()];
        let setting = |name: &str| setting(&image, name);
        for name in frontend.sets() {
            let set = (declared.tree_set(name))
                .filter(|&set| declared.tree_sets[set.index()].whole())
                .ok_or_else(|| {
                    Error::new(
                        "not_whole_tree_set",
                        format!("{name} is not a whole tree set"),
                    )
                })?;
            frontend.load(name, &setting)?;
            sets[set.index()] = Some(name);
        }
        let unsourced =
            (declared.tree_sets.iter().zip(&sets)).find(|(s, f)| s.whole() && f.is_none());
        if let Some((set, _)) = unsourced {
            return Err(Error::new(
                "tree_set_without_source",
                format!("tree set {} has no source", set.name),
            ));
        }
        let dirts = (Dirt::of(&image.plan, false), Dirt::of(&image.plan, true));
        let engine = Engine {
            routes,
            scopes: scopes.iter().map(|(name, _)| *name).collect(),
            sets,
            hooks,
            dirts,
            observer: Observed {
                group: group.into(),
                observer: self.observer,
            },
            image,
            frontend,
            program,
        };
        #[cfg(feature = "profile")]
        engine.announce_plan();
        Ok(engine)
    }
}

impl Engine {
    pub fn builder() -> EngineBuilder {
        EngineBuilder {
            frontend: None,
            rules: None,
            modules: Vec::new(),
            config: Config::UNLIMITED,
            observer: Arc::new(()),
        }
    }

    pub fn config(&self) -> &Config {
        &self.image.config
    }

    pub fn row_shapes(&self) -> &[crate::program::RowShape] {
        &self.image.plan.rows
    }

    pub fn plan(&self) -> String {
        self.image.plan.dump()
    }

    pub fn vocab(&self) -> Vocab<'_> {
        Vocab {
            symbols: &self.image.symbols,
            declared: &self.image.plan.declared,
        }
    }

    /// A whole-rules list setting, as the frontend's load sees it.
    pub fn setting(&self, name: &str) -> Vec<Vec<String>> {
        setting(&self.image, name)
    }

    #[cfg(feature = "profile")]
    fn announce_plan(&self) {
        let plan = &self.image.plan;
        let mut parent = vec![None; plan.nodes.len()];
        for (at, node) in plan.nodes.iter().enumerate() {
            for &c in &node.children {
                parent[c as usize].get_or_insert(at as u32);
            }
        }
        for (at, node) in plan.nodes.iter().enumerate() {
            self.on(Event::Plan {
                at: at as u32,
                parent: parent[at],
                kind: node.kind(),
                name: &node.name,
            });
        }
    }

    pub fn on(&self, e: Event<'_>) {
        self.observer.on(e);
    }

    fn route(&self, grammar: &str) -> usize {
        self.scopes
            .iter()
            .position(|s| *s == Some(grammar))
            .unwrap_or(0)
    }

    /// The rules a tree runs: its grammar's, in the variant its active guards pick; a whole-set tree runs the whole rules.
    pub(crate) fn rules_of(&self, tree: &Tree) -> usize {
        if tree.grammar.is_empty() {
            return self.image.plan.whole_rules;
        }
        let variants = &self.routes[self.route(&tree.grammar)].1;
        (variants.iter())
            .find(|(active, _)| *active == tree.guards)
            .map_or(variants[0].1, |&(_, at)| at)
    }

    pub(crate) fn variant(&self, grammar: &str, active: &[u32]) -> Vec<u32> {
        (self.routes[self.route(grammar)].0.iter().copied())
            .filter(|g| active.contains(g))
            .collect()
    }

    pub(crate) fn build(
        &self,
        grammar: &str,
        input: Input<'_>,
        meter: &Meter,
    ) -> Result<(Tree, Option<Stop>), Stop> {
        let (TreeBuilder(mut tree), cut) =
            self.frontend
                .build(grammar, &[input], self.vocab(), &self.image.config, meter)?;
        if tree.grammar.is_empty() {
            tree.grammar = grammar.into();
        }
        Ok((tree, cut))
    }
}

fn program_hash(source: &PipelineSource, scopes: &[(Option<&str>, bool)]) -> u64 {
    let texts = [source.pipeline]
        .into_iter()
        .chain(source.modules.iter().flat_map(|(n, y)| [*n, *y]))
        .chain(scopes.iter().map(|(s, _)| s.unwrap_or("")));
    let mut bytes = Vec::new();
    for text in texts {
        bytes.extend_from_slice(text.as_bytes());
        bytes.push(0);
    }
    twox_hash::XxHash3_64::oneshot(&bytes)
}

fn setting(image: &Image, name: &str) -> Vec<Vec<String>> {
    match image.plan.setting.get(name) {
        Some(DataSpec::List(entries)) => entries.iter().map(DataSpec::texts).collect(),
        _ => Vec::new(),
    }
}

/// Why an input has no tree: one row of the failures resource.
#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Failure {
    pub name: String,
    pub reason: String,
    pub bytes: u64,
    pub stop: Option<Stop>,
}

#[derive(Default)]
pub struct Report {
    pub changed: Vec<String>,
    pub removed: Vec<String>,
    pub rows: Vec<Row>,
    pub counters: Counters,
    pub failures: Vec<Failure>,
}
