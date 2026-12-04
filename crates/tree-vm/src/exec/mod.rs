mod edit;
mod ops;
pub(crate) mod res;
mod session;
pub(crate) mod store;
mod work;

use std::sync::Arc;

use crate::base::error::Error;
use crate::base::id::Id;
pub use crate::exec::session::{Attr, Fingerprint, Link, Session};
use crate::observe::{Event, Observed, Observer};
use crate::program::DataSpec;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::program::load::{PipelineSource, Routes};
use crate::program::out::Row;
use crate::program::routing::Routing;
use crate::sentinel::config::Config;
use crate::sentinel::{Meter, Stop};
use crate::tree::symbols::TreeSet;
use crate::tree::symbols::{Symbols, Vocab};
use crate::tree::{Tree, TreeBuilder};
use crate::vm::cx::{Hooks, Module, register};

/// One input as the client hands it over: an opaque name, its print and size, and its content.
/// The engine fills `grammar` with the route that claims it.
#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub name: &'a str,
    pub grammar: Option<&'a str>,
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

pub trait Frontend: Send + Sync {
    /// Takes a whole set's settings from the rules that walk it.
    fn load(
        &mut self,
        _set: &str,
        _setting: &dyn Fn(&str) -> Vec<Vec<String>>,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Whether a whole set's tree reads this input's content.
    fn joins(&self, _set: &str, _name: &str) -> bool {
        false
    }

    /// Builds one tree: an input's or a mount's grammar from one input, a whole set's from every
    /// input, or a failure's placeholder from its input.
    fn build(
        &self,
        grammar: &str,
        inputs: &[Input<'_>],
        vocab: Vocab<'_>,
        config: &Config,
        limits: &Meter,
    ) -> Result<(TreeBuilder, Option<Stop>), Stop>;
}

/// A whole set's tree: its set, and the rule set that walks it.
pub(crate) struct Whole {
    pub(crate) name: String,
    pub(crate) set: Id<TreeSet>,
    pub(crate) rules: usize,
}

pub struct Engine {
    pub(crate) routing: Routing,
    pub(crate) routes: Routes,
    /// Per route, the whole sets its partitions read.
    pub(crate) reads: Vec<Vec<Id<TreeSet>>>,
    pub(crate) wholes: Vec<Whole>,
    pub(crate) failures: usize,
    /// Per rule set, the whole set each declared set name resolves to.
    pub(crate) binds: Vec<Vec<(Id<TreeSet>, Id<TreeSet>)>>,
    pub(crate) image: Image,
    pub(crate) hooks: Vec<Hooks>,
    pub(crate) observer: Observed,
    pub(crate) frontend: Box<dyn Frontend>,
    /// Keys a saved session to the rules and routing that built it.
    pub(crate) program: u64,
    pub(crate) pool: rayon::ThreadPool,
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

    pub fn rules(mut self, source: PipelineSource) -> Self {
        self.rules = Some(source);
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
        let program = program_hash(&source);
        let (modules, hooks): (Vec<_>, Vec<_>) = self.modules.into_iter().unzip();
        let (image, routes, rules) =
            crate::program::load::load(Symbols::default(), &source, modules, self.config)?;
        let routing = source.routing;
        let declared = &image.runtime.declared;
        let (&failures, rules) = rules.split_last().expect("failures have a rule set");
        let wholes: Vec<Whole> = (routing.live_sets().zip(rules))
            .map(|(set, &rules)| Whole {
                name: set.name.clone(),
                set: declared.tree_set(&set.name).expect("a declared whole set"),
                rules,
            })
            .collect();
        for whole in &wholes {
            frontend.load(&whole.name, &|name| setting(&image, whole.rules, name))?;
        }
        let sourced =
            |at: usize| (declared.tree_sets.iter()).any(|s| s.of == Some(Id::new(at as u32)));
        let unsourced = (declared.tree_sets.iter().enumerate())
            .find(|&(at, s)| s.whole() && s.of.is_none() && !sourced(at));
        if let Some((_, set)) = unsourced {
            return Err(Error::new(
                "tree_set_without_source",
                format!("tree set {} has no source", set.name),
            ));
        }
        let of = |set: Id<TreeSet>| declared.tree_sets[set.index()].of.expect("a whole set");
        let reads: Vec<Vec<Id<TreeSet>>> = (routing.routes.iter())
            .map(|r| {
                (wholes.iter())
                    .filter(|w| r.reads.contains(&w.name))
                    .map(|w| w.set)
                    .collect()
            })
            .collect();
        let mut binds: Vec<Option<Vec<_>>> = vec![None; image.runtime.data.len()];
        let mut bind = |rules: usize, sets: Vec<(Id<TreeSet>, Id<TreeSet>)>| match binds[rules]
            .replace(sets.clone())
        {
            Some(prior) if prior != sets => Err(Error::new(
                "rules_bind_twice",
                "two routes with the same rules read different whole sets",
            )),
            _ => Ok(()),
        };
        for (r, (_, variants)) in routes.iter().enumerate() {
            for &(_, at) in variants {
                bind(at, reads[r].iter().map(|&s| (of(s), s)).collect())?;
            }
        }
        for whole in &wholes {
            bind(whole.rules, vec![(of(whole.set), whole.set)])?;
        }
        let mut first: Vec<(Id<TreeSet>, Id<TreeSet>)> = Vec::new();
        for whole in &wholes {
            if !first.iter().any(|&(o, _)| o == of(whole.set)) {
                first.push((of(whole.set), whole.set));
            }
        }
        bind(failures, first)?;
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(image.config.threads)
            .stack_size(image.config.stack_bytes)
            .build()
            .map_err(|e| Error::new("thread_pool", e.to_string()))?;
        let engine = Engine {
            pool,
            routing,
            routes,
            reads,
            wholes,
            failures,
            binds: binds.into_iter().map(Option::unwrap_or_default).collect(),
            hooks,
            observer: Observed {
                group: "".into(),
                observer: self.observer,
            },
            image,
            frontend,
            program,
        };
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
        &self.image.runtime.rows
    }

    pub fn plan(&self) -> String {
        self.image.plan.dump()
    }

    pub fn vocab(&self) -> Vocab<'_> {
        Vocab {
            symbols: &self.image.symbols,
            declared: &self.image.runtime.declared,
        }
    }

    pub fn routing(&self) -> &Routing {
        &self.routing
    }

    /// A whole set's list setting, as the frontend's load sees it.
    pub fn setting(&self, set: &str, name: &str) -> Vec<Vec<String>> {
        (self.wholes.iter().find(|w| w.name == set))
            .map_or_else(Vec::new, |w| setting(&self.image, w.rules, name))
    }

    pub fn on(&self, e: Event<'_>) {
        self.observer.on(e);
    }

    fn route(&self, grammar: &str) -> Option<usize> {
        self.routing.routes.iter().position(|r| r.name == grammar)
    }

    /// The rules a tree runs: its route's, in the variant its active guards pick; a whole set's
    /// tree runs its set's rules, and a failure's the failures rules.
    pub(crate) fn rules_of(&self, tree: &Tree) -> usize {
        let Some(route) = self.route(&tree.grammar) else {
            return (self.wholes.iter())
                .find(|w| w.name == tree.grammar)
                .map_or(self.failures, |w| w.rules);
        };
        let variants = &self.routes[route].1;
        (variants.iter())
            .find(|(active, _)| *active == tree.guards)
            .map_or(variants[0].1, |&(_, at)| at)
    }

    /// The guards of a route's rule variant among those its whole sets matched.
    pub(crate) fn variant(&self, grammar: &str, active: &[Vec<u32>]) -> Vec<u32> {
        let Some(route) = self.route(grammar) else {
            return Vec::new();
        };
        (self.routes[route].0.iter().copied())
            .filter(|g| active[route].contains(g))
            .collect()
    }

    /// The whole set a declared set name resolves to under a rule set.
    pub(crate) fn bind(&self, rules: usize, set: Id<TreeSet>) -> Id<TreeSet> {
        (self.binds[rules].iter())
            .find(|&&(of, _)| of == set)
            .map_or(set, |&(_, to)| to)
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

fn program_hash(source: &PipelineSource) -> u64 {
    let routing = format!("{:?}", source.routing);
    let texts = [source.pipeline]
        .into_iter()
        .chain(source.modules.iter().flat_map(|(n, y)| [*n, *y]))
        .chain([routing.as_str()]);
    let mut bytes = Vec::new();
    for text in texts {
        bytes.extend_from_slice(text.as_bytes());
        bytes.push(0);
    }
    twox_hash::XxHash3_64::oneshot(&bytes)
}

fn setting(image: &Image, rules: usize, name: &str) -> Vec<Vec<String>> {
    match image.runtime.settings[rules].get(name) {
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
    pub failures: Vec<Failure>,
}
