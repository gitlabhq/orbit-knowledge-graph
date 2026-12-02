use crate::base::error::Error;
use crate::base::state::State;
use crate::observe::{Event, Outcome, VmCounts};
use crate::program::Pipeline;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::program::load::{PipelineSource, Program, Rules, Validated};
use crate::run::{Engine, Frontend, Input, Route};
use crate::sentinel::config::Config;
use crate::sentinel::{Meter, Stop};
use crate::syntax::DataSpec;
use crate::tree::symbols::{Symbols, Vocab};
use crate::tree::{Building, Tree, TreeBuilder};
use crate::vm::cx::{Hooks, Module, register};

#[derive(Clone, Copy)]
pub struct Settings<'a> {
    pipeline: &'a Pipeline,
    rules: usize,
}

impl<'a> Settings<'a> {
    pub fn list(&self, name: &str) -> Vec<Vec<String>> {
        match self.pipeline.setting(self.rules, name) {
            Some(DataSpec::List(entries)) => entries.iter().map(DataSpec::texts).collect(),
            _ => Vec::new(),
        }
    }
}

pub struct EngineBuilder {
    frontend: Option<Box<dyn Frontend>>,
    rules: Option<PipelineSource>,
    modules: Vec<(Registration, Hooks)>,
    config: Config,
    symbols: Option<Symbols>,
    observer: std::sync::Arc<dyn crate::observe::Observer>,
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

    pub fn observer(mut self, observer: std::sync::Arc<dyn crate::observe::Observer>) -> Self {
        self.observer = observer;
        self
    }

    pub(crate) fn symbols(mut self, symbols: Symbols) -> Self {
        self.symbols = Some(symbols);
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
            .map(|scope| (scope.name, scope.reads))
            .collect();
        if scopes.is_empty() {
            return Err(Error::new(
                "needs_per_input_source",
                "an engine needs a per-input source",
            ));
        }
        let group = scopes.iter().find_map(|(scope, _)| *scope);
        let (modules, hooks): (Vec<_>, Vec<_>) = self.modules.into_iter().unzip();
        let State {
            data: Rules { symbols, hash },
            stage:
                Validated {
                    pipeline,
                    declared,
                    of_source,
                    whole_rules,
                },
        } = Program::read(self.symbols.unwrap_or_default(), &source, &scopes)?
            .compose(&scopes)?
            .build(modules)?
            .validate()?;
        let mut sets: Vec<Option<&'static str>> = declared.tree_sets.iter().map(|_| None).collect();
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
            frontend.load(
                name,
                Settings {
                    pipeline: &pipeline,
                    rules: whole_rules,
                },
            )?;
            sets[set.index()] = Some(name);
        }
        if let Some(missing) = declared
            .tree_sets
            .iter()
            .zip(&sets)
            .find(|(s, f)| !s.per_input && f.is_none())
        {
            return Err(Error::new(
                "tree_set_without_source",
                format!("tree set {} has no source", missing.0.name),
            ));
        }
        Ok(Engine {
            routes: of_source,
            sets,
            hooks,
            observer: crate::observe::Observed {
                group: group.unwrap_or("").into(),
                observer: self.observer,
            },
            image: Image {
                symbols,
                declared,
                config: self.config,
                pipeline,
                whole_rules,
                program_hash: hash,
            },
            frontend,
            walker: Box::new(crate::run::walk::PhaseWalk),
        })
    }
}

impl Engine {
    pub fn row_shapes(&self) -> &[crate::program::RowShape] {
        &self.image.pipeline.rows
    }

    pub(crate) fn on(&self, e: Event<'_>) {
        self.observer.on(e);
    }

    pub(crate) fn exit<T>(&self, walked: Result<T, Stop>, counts: VmCounts) -> Result<T, Stop> {
        let outcome = match walked {
            Ok(_) => Outcome::Done,
            Err(_) => Outcome::Killed,
        };
        let walked = walked.map_err(|killed| self.killed(killed));
        self.on(Event::Exit { outcome, counts });
        walked
    }

    pub(crate) fn killed(&self, killed: Stop) -> Stop {
        self.on(Event::Killed(&killed));
        killed
    }

    pub fn builder() -> EngineBuilder {
        EngineBuilder {
            rules: None,
            modules: Vec::new(),
            config: Config::UNLIMITED,
            symbols: None,
            frontend: None,
            observer: std::sync::Arc::new(()),
        }
    }

    pub(crate) fn build_input(
        &self,
        input: Input<'_>,
        budget: &Meter,
    ) -> Result<(Tree<Building>, Option<Stop>), Stop> {
        let log = crate::run::machine::Log::new(false);
        let state = crate::run::machine::Machine::start(
            self,
            &log,
            "parse",
            crate::run::machine::Phase::Start,
        );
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
        let budget = &budget;
        let route = Route::Input(self.frontend.route(input.label).unwrap_or(0));
        let built = budget.spend(0).and_then(|()| {
            self.frontend
                .build(route, &[input], self.vocab(), &self.image.config, budget)
        });
        let (TreeBuilder(tree), cut) = self.exit(built, VmCounts::default())?;
        state.end(crate::run::machine::Phase::Stable);
        Ok((tree, cut))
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

    pub(crate) fn rules_of(
        &self,
        trees: crate::tree::Trees<'_>,
        ti: crate::base::id::Id<crate::tree::Tree>,
    ) -> usize {
        let tree = trees.get(ti);
        if let Some(m) = tree.mount {
            let route = self
                .frontend
                .named(self.image.symbols.syms.name(m.frontend));
            return self.routes[route.unwrap_or(0)];
        }
        match trees.set_of(ti) == self.image.declared.input_set() {
            true => self.routes[self.frontend.route(&tree.label).unwrap_or(0)],
            false => self.image.whole_rules,
        }
    }
}
