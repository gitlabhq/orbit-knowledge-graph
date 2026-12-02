use crate::Error;
use crate::base::state::State;
use crate::observe::{Event, Outcome, Vm, VmCounts};
use crate::program::Pipeline;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::program::load::{PipelineSource, Program, Rules, Validated};
use crate::run::{Engine, Frontend, Input, Source};
use crate::sentinel::config::Config;
use crate::sentinel::{Cut, Killed, Limits, Meter};
use crate::syntax::DataSpec;
use crate::tree::symbols::Symbols;
use crate::tree::{Building, Tree};
use crate::vm::cx::{Hooks, Module, register};

#[derive(Clone, Copy)]
pub struct Settings<'a> {
    pipeline: &'a Pipeline,
    rules: usize,
}

impl<'a> Settings<'a> {
    pub fn get(&self, name: &str) -> Option<&'a DataSpec> {
        self.pipeline.setting(self.rules, name)
    }
}

pub(crate) struct Mounted {
    pub(crate) source: Box<dyn Source>,
    pub(crate) rules: usize,
    reads: bool,
}

pub struct EngineBuilder {
    sources: Vec<(Box<dyn Source>, Option<&'static str>, bool)>,
    rules: Option<PipelineSource>,
    modules: Vec<(Registration, Hooks)>,
    config: Config,
    symbols: Option<Symbols>,
    frontend: Box<dyn Frontend>,
}

impl EngineBuilder {
    pub fn frontend(mut self, frontend: Box<dyn Frontend>) -> Self {
        self.frontend = frontend;
        self
    }

    pub fn source(mut self, source: Box<dyn Source>, scope: Option<&'static str>) -> Self {
        self.sources.push((source, scope, true));
        self
    }

    pub fn embedded(mut self, source: Box<dyn Source>, scope: Option<&'static str>) -> Self {
        self.sources.push((source, scope, false));
        self
    }

    pub fn rules(mut self, rules: PipelineSource) -> Self {
        self.rules = Some(rules);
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

    pub fn symbols(mut self, symbols: Symbols) -> Self {
        self.symbols = Some(symbols);
        self
    }

    pub fn build(self) -> Result<Engine, Error> {
        let source = self
            .rules
            .ok_or_else(|| Error("an engine needs rules".into()))?;
        let group = self.sources.iter().find_map(|(_, scope, _)| *scope);
        let (mut whole, mut per_input) = (Vec::new(), Vec::new());
        for (s, scope, reads) in self.sources {
            match s.set().map(str::to_owned) {
                Some(set) => whole.push((set, s)),
                None => per_input.push((s, scope, reads)),
            }
        }
        if per_input.is_empty() {
            return Err(Error("an engine needs a per-input source".into()));
        }
        let scopes: Vec<(Option<&str>, bool)> = per_input
            .iter()
            .map(|(_, scope, reads)| (*scope, *reads))
            .collect();
        let (modules, hooks): (Vec<_>, Vec<_>) = self.modules.into_iter().unzip();
        let State {
            data: Rules { symbols, hash },
            stage:
                Validated {
                    pipeline,
                    of_source,
                    whole_rules,
                },
        } = Program::read(self.symbols.unwrap_or_default(), &source, &scopes)?
            .compose(&scopes)?
            .build(modules)?
            .validate()?;
        let sources: Vec<Mounted> = per_input
            .into_iter()
            .zip(of_source)
            .map(|((source, _, reads), rules)| Mounted {
                source,
                rules,
                reads,
            })
            .collect();
        let mut sets: Vec<Option<Box<dyn Source>>> =
            symbols.tree_sets().iter().map(|_| None).collect();
        for (name, mut source) in whole {
            let set = symbols
                .tree_set(&name)
                .filter(|&set| !symbols.tree_sets()[set.index()].per_input)
                .ok_or_else(|| Error(format!("{name} is not a whole tree set")))?;
            source.load(Settings {
                pipeline: &pipeline,
                rules: whole_rules,
            })?;
            sets[set.index()] = Some(source);
        }
        if let Some(missing) = symbols
            .tree_sets()
            .iter()
            .zip(&sets)
            .find(|(s, f)| !s.per_input && f.is_none())
        {
            return Err(Error(format!("tree set {} has no source", missing.0.name)));
        }
        Ok(Engine {
            sources,
            sets,
            hooks,
            image: Image {
                symbols,
                config: self.config,
                pipeline,
                whole_rules,
                program_hash: hash,
            },
            observer: crate::observe::active(group.unwrap_or("")),
            frontend: self.frontend,
            walker: Box::new(crate::run::walk::PhaseWalk),
        })
    }
}

impl Engine {
    pub fn row_shapes(&self) -> &[crate::RowShape] {
        &self.pipeline.rows
    }

    pub(crate) fn on(&self, e: crate::observe::Event<'_>) {
        crate::observe::Observer::on(&self.observer, e);
    }

    pub(crate) fn exit<T>(&self, walked: Result<T, Killed>, counts: VmCounts) -> Result<T, Killed> {
        let outcome = match walked {
            Ok(_) => Outcome::Done,
            Err(_) => Outcome::Killed,
        };
        let walked = walked.map_err(|killed| self.killed(killed));
        self.on(Event::Vm(counts.exit(outcome)));
        walked
    }

    pub(crate) fn killed(&self, killed: Killed) -> Killed {
        self.on(crate::observe::Event::Killed(&killed));
        killed
    }

    pub fn builder() -> EngineBuilder {
        EngineBuilder {
            sources: Vec::new(),
            rules: None,
            modules: Vec::new(),
            config: Config::UNLIMITED,
            symbols: None,
            frontend: Box::new(()),
        }
    }

    pub fn build_input(
        &self,
        input: Input<'_>,
        budget: &Limits,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        let log = crate::run::machine::Log::new(false);
        let state = crate::run::machine::Machine::start(
            self,
            &log,
            "parse",
            crate::run::machine::Phase::Start,
        );
        self.on(Event::Vm(Vm::Enter {
            phase: "parse",
            round: None,
            tree: input.label,
        }));
        let source = &self
            .mounted_for(input.label)
            .unwrap_or(&self.sources[0])
            .source;
        let built = budget
            .check()
            .and_then(|()| source.build(&[input], &self.symbols, &self.config, budget));
        let (tree, cut) = self.exit(built, VmCounts::default())?;
        state.end(crate::run::machine::Phase::Stable);
        Ok((tree, cut))
    }

    pub fn reads(&self, label: &str) -> bool {
        self.mounted_for(label).is_some()
    }

    pub fn set_reads(&self, label: &str) -> bool {
        self.sets.iter().flatten().any(|s| s.accepts(label))
    }

    pub(crate) fn set_source(
        &self,
        set: crate::Id<crate::tree::symbols::TreeSet>,
    ) -> Option<&dyn Source> {
        self.sets[set.index()].as_deref()
    }

    fn mounted_for(&self, label: &str) -> Option<&Mounted> {
        self.sources
            .iter()
            .find(|m| m.reads && m.source.accepts(label))
    }

    pub(crate) fn source_named(&self, name: &str) -> Option<&Mounted> {
        self.sources.iter().find(|m| m.source.named(name))
    }

    fn rules_index(&self, label: &str) -> usize {
        self.mounted_for(label).unwrap_or(&self.sources[0]).rules
    }

    pub(crate) fn rules_of(
        &self,
        trees: crate::tree::Trees<'_>,
        ti: crate::Id<crate::tree::Tree>,
    ) -> usize {
        let tree = trees.get(ti);
        if let Some(m) = tree.mount {
            return self
                .source_named(self.symbols.syms.resolve(m.frontend))
                .unwrap_or(&self.sources[0])
                .rules;
        }
        match trees.set_of(ti) == self.symbols.input_set() {
            true => self.rules_index(&tree.label),
            false => self.whole_rules,
        }
    }
}
