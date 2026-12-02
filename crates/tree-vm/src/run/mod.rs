pub(crate) mod drive;
pub(crate) mod walk;

use std::cell::RefCell;
use std::sync::Arc;
use std::time::Duration;

use crate::base::error::Error;
use crate::base::id::Id;
use crate::observe::{Event, Observer, Outcome, Transition, VmCounts};
use crate::program::DataSpec;
use crate::program::counters::Counters;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::program::load::PipelineSource;
use crate::program::out::Row;
use crate::sentinel::config::Config;
use crate::sentinel::{Meter, Stop};
use crate::tree::symbols::{Symbols, Vocab};
use crate::tree::{Building, Tree, TreeBuilder, Trees};
use crate::vm::cx::{Hooks, Module, register};

#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub label: &'a str,
    pub text: Option<&'a str>,
}

pub struct Scope {
    pub name: Option<&'static str>,
    pub reads: bool,
}

#[derive(Clone, Copy)]
pub enum Route<'a> {
    Input(usize),
    Set(&'a str),
}

pub trait Frontend: Send + Sync {
    fn scopes(&self) -> Vec<Scope>;

    fn sets(&self) -> Vec<&'static str> {
        Vec::new()
    }

    fn route(&self, label: &str) -> Option<usize>;

    fn candidate(&self, label: &str) -> bool {
        self.route(label).is_some()
    }

    fn in_set(&self, _label: &str) -> bool {
        false
    }

    fn named(&self, _name: &str) -> Option<usize> {
        None
    }

    fn load(
        &mut self,
        _set: &str,
        _setting: &dyn Fn(&str) -> Vec<Vec<String>>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn build(
        &self,
        route: Route<'_>,
        inputs: &[Input<'_>],
        vocab: Vocab<'_>,
        config: &Config,
        limits: &Meter,
    ) -> Result<(TreeBuilder, Option<Stop>), Stop>;

    fn frozen(&self, _label: &str, _vocab: Vocab<'_>) -> Vec<(u32, u32)> {
        Vec::new()
    }
}

pub struct Engine {
    pub(crate) routes: Vec<(Vec<u32>, Vec<(Vec<u32>, usize)>)>,
    pub(crate) sets: Vec<Option<&'static str>>,
    pub(crate) image: Image,
    pub(crate) hooks: Vec<Hooks>,
    pub(crate) observer: crate::observe::Observed,
    pub(crate) frontend: Box<dyn Frontend>,
    pub(crate) walker: Box<dyn walk::Walker>,
}

pub struct EngineBuilder {
    frontend: Option<Box<dyn Frontend>>,
    rules: Option<PipelineSource>,
    modules: Vec<(Registration, Hooks)>,
    config: Config,
    symbols: Symbols,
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

    pub(crate) fn symbols(mut self, symbols: Symbols) -> Self {
        self.symbols = symbols;
        self
    }

    pub fn build(self) -> Result<Engine, Error> {
        let source = self
            .rules
            .ok_or_else(|| Error::new("needs_rules", "an engine needs rules"))?;
        let mut frontend = self
            .frontend
            .ok_or_else(|| Error::new("needs_frontend", "an engine needs a frontend"))?;
        let scopes: Vec<(Option<&str>, bool)> = frontend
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
        let (modules, hooks): (Vec<_>, Vec<_>) = self.modules.into_iter().unzip();
        let (image, routes) =
            crate::program::load::load(self.symbols, &source, &scopes, modules, self.config)?;
        let declared = &image.declared;
        let mut sets: Vec<Option<&'static str>> = vec![None; declared.tree_sets.len()];
        let setting = |name: &str| match image.pipeline.setting(image.whole_rules, name) {
            Some(DataSpec::List(entries)) => entries.iter().map(DataSpec::texts).collect(),
            _ => Vec::new(),
        };
        for name in frontend.sets() {
            let set = declared
                .tree_set(name)
                .filter(|&set| !declared.tree_sets[set.index()].per_input)
                .ok_or_else(|| {
                    Error::new(
                        "not_whole_tree_set",
                        format!("{name} is not a whole tree set"),
                    )
                })?;
            frontend.load(name, &setting)?;
            sets[set.index()] = Some(name);
        }
        if let Some((missing, _)) = declared
            .tree_sets
            .iter()
            .zip(&sets)
            .find(|(s, f)| !s.per_input && f.is_none())
        {
            return Err(Error::new(
                "tree_set_without_source",
                format!("tree set {} has no source", missing.name),
            ));
        }
        Ok(Engine {
            routes,
            sets,
            hooks,
            observer: crate::observe::Observed {
                group: group.into(),
                observer: self.observer,
            },
            image,
            frontend,
            walker: Box::new(walk::PhaseWalk),
        })
    }
}

impl Engine {
    pub fn builder() -> EngineBuilder {
        EngineBuilder {
            frontend: None,
            rules: None,
            modules: Vec::new(),
            config: Config::UNLIMITED,
            symbols: Symbols::default(),
            observer: Arc::new(()),
        }
    }

    pub fn config(&self) -> &Config {
        &self.image.config
    }

    pub fn row_shapes(&self) -> &[crate::program::RowShape] {
        &self.image.pipeline.rows
    }

    pub fn vocab(&self) -> Vocab<'_> {
        Vocab {
            symbols: &self.image.symbols,
            declared: &self.image.declared,
        }
    }

    pub fn reads(&self, label: &str) -> bool {
        self.frontend.route(label).is_some()
    }

    pub fn set_reads(&self, label: &str) -> bool {
        self.frontend.in_set(label)
    }

    pub(crate) fn on(&self, e: Event<'_>) {
        self.observer.on(e);
    }

    pub(crate) fn exit<T>(&self, walked: Result<T, Stop>, counts: VmCounts) -> Result<T, Stop> {
        let outcome = match walked {
            Ok(_) => Outcome::Done,
            Err(_) => Outcome::Killed,
        };
        let walked = walked.inspect_err(|killed| self.on(Event::Killed(killed)));
        self.on(Event::Exit { outcome, counts });
        walked
    }

    pub(crate) fn build_input(
        &self,
        input: Input<'_>,
        budget: &Meter,
    ) -> Result<(Tree<Building>, Option<Stop>), Stop> {
        let log = Log::new(self, false);
        log.go("phase", "parse", "", "start", None);
        self.on(Event::Enter {
            phase: "parse",
            round: None,
            tree: input.label,
        });
        let parse = &self.image.pipeline.parse;
        let budget = match &parse.key {
            Some(key) => budget.input(&self.image.config, parse.label, key, input.label),
            None => budget.clone(),
        };
        let route = Route::Input(self.frontend.route(input.label).unwrap_or(0));
        let built = budget.spend(0).and_then(|()| {
            self.frontend
                .build(route, &[input], self.vocab(), &self.image.config, &budget)
        });
        let (TreeBuilder(tree), cut) = self.exit(built, VmCounts::default())?;
        log.go("phase", "parse", "start", "stable", None);
        Ok((tree, cut))
    }

    pub(crate) fn rules_of(&self, trees: Trees<'_>, ti: Id<Tree>) -> usize {
        let tree = trees.get(ti);
        let route = match tree.mount {
            Some(m) => (self.frontend).named(self.image.symbols.syms.name(m.frontend)),
            None if trees.set_of(ti) == self.image.declared.input_set() => {
                self.frontend.route(&tree.label)
            }
            None => return self.image.whole_rules,
        };
        self.rules(route.unwrap_or(0), &tree.guards)
    }

    fn rules(&self, route: usize, variant: &[u32]) -> usize {
        let variants = &self.routes[route].1;
        (variants.iter())
            .find(|(active, _)| active == variant)
            .map_or(variants[0].1, |&(_, at)| at)
    }

    pub(crate) fn variant(&self, label: &str, active: &[u32]) -> Vec<u32> {
        let Some(route) = self.frontend.route(label) else {
            return Vec::new();
        };
        (self.routes[route].0.iter().copied())
            .filter(|g| active.contains(g))
            .collect()
    }
}

pub(crate) struct Log<'e> {
    engine: &'e Engine,
    kept: Option<RefCell<Vec<Transition>>>,
}

impl<'e> Log<'e> {
    pub(crate) fn new(engine: &'e Engine, keep: bool) -> Self {
        let keep = keep && Report::KEEPS && engine.image.config.log;
        Self {
            engine,
            kept: keep.then(Default::default),
        }
    }

    pub(crate) fn go(
        &self,
        machine: &'static str,
        of: &str,
        from: &'static str,
        to: &'static str,
        at: Option<usize>,
    ) {
        let transition = Transition {
            machine,
            of: of.to_string(),
            at,
            from,
            to,
        };
        self.engine.on(Event::Transition(&transition));
        if let Some(kept) = &self.kept {
            kept.borrow_mut().push(transition);
        }
    }

    pub(crate) fn take(self) -> Vec<Transition> {
        self.kept.map(RefCell::into_inner).unwrap_or_default()
    }
}

#[derive(Default)]
pub struct Report {
    pub changed: Vec<String>,
    pub removed: Vec<String>,
    pub inputs: Vec<Parsed>,
    pub unread: Vec<String>,
    pub rows: Vec<Row>,
    pub kills: Vec<Stop>,
    pub cuts: Vec<Stop>,
    pub counters: Counters,
    #[cfg(feature = "testkit")]
    pub log: Vec<Transition>,
    #[cfg(feature = "testkit")]
    pub checkpoints: Vec<crate::session::Snapshot>,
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
    pub(crate) fn keep(&mut self, step: crate::session::Snapshot) {
        #[cfg(feature = "testkit")]
        self.checkpoints.push(step);
    }
}
