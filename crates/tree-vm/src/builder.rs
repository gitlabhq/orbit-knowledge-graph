use crate::config::Config;
use crate::cx::{Hooks, Module, register};
use crate::host::Registration;
use crate::image::Image;
use crate::intern::Symbols;
use crate::rules::{PipelineSource, Program, Rules, Validated};
use crate::sentinel::{Cut, Killed, Sentinel};
use crate::spec::DataSpec;
use crate::state::State;
use crate::tree::{Building, Tree};
use crate::{Error, Pipeline};

#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub label: &'a str,
    pub text: Option<&'a str>,
}

pub trait Source: Send + Sync {
    fn set(&self) -> Option<&str> {
        None
    }

    fn accepts(&self, label: &str) -> bool;

    fn named(&self, _name: &str) -> bool {
        false
    }

    fn load(&mut self, _settings: Settings<'_>) -> Result<(), Error> {
        Ok(())
    }

    fn build(
        &self,
        inputs: &[Input<'_>],
        symbols: &Symbols,
        config: &Config,
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed>;
}

pub trait Frontend: Send + Sync {
    fn frozen(&self, _group: &mut [Tree], _lang: &Symbols) {}
}

impl Frontend for () {}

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

pub struct Engine {
    pub(crate) sources: Vec<Mounted>,
    pub(crate) sets: Vec<Option<Box<dyn Source>>>,
    pub(crate) image: Image,
    pub(crate) hooks: Vec<Hooks>,
    pub(crate) observer: crate::observe::Active,
    pub(crate) frontend: Box<dyn Frontend>,
}

impl std::ops::Deref for Engine {
    type Target = Image;

    fn deref(&self) -> &Image {
        &self.image
    }
}

impl std::ops::DerefMut for Engine {
    fn deref_mut(&mut self) -> &mut Image {
        &mut self.image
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
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        use crate::observe::Event;
        let log = crate::machine::Log::new(false);
        let state =
            crate::machine::Machine::start(self, &log, "parse", crate::machine::Phase::Start);
        self.on(Event::TreeStart {
            phase: "parse",
            label: input.label,
        });
        budget.check().map_err(|killed| self.killed(killed))?;
        let source = &self
            .mounted_for(input.label)
            .unwrap_or(&self.sources[0])
            .source;
        let (tree, cut) = source
            .build(&[input], &self.symbols, &self.config, budget)
            .map_err(|killed| self.killed(killed))?;
        self.on(Event::TreeEnd);
        state.end(crate::machine::Phase::Stable);
        Ok((tree, cut))
    }

    pub fn reads(&self, label: &str) -> bool {
        self.mounted_for(label).is_some()
    }

    pub fn set_reads(&self, label: &str) -> bool {
        self.sets.iter().flatten().any(|s| s.accepts(label))
    }

    pub(crate) fn set_source(&self, set: crate::Id<crate::intern::TreeSet>) -> Option<&dyn Source> {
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
