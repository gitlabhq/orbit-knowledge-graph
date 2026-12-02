//! An engine: the pipeline compiled over every source's rule set in one
//! interner, its sources, and its configuration. Built once and shared
//! between runs.

use crate::config::Config;
use crate::host::{Module, Registration, register};
use crate::intern::Symbols;
use crate::rules::{Program, Rules, Validated};
use crate::sentinel::{Cut, Killed, Sentinel};
use crate::spec::DataSpec;
use crate::state::State;
use crate::tree::{Building, Tree};
use crate::{Error, Pipeline};

/// One input a source builds from: its label, and its text when it was read.
#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub label: &'a str,
    pub text: Option<&'a str>,
}

/// Builds trees whose kinds are the pipeline's. A source without a set
/// builds one tree per input it accepts, from a one-input slice; a source
/// with a set builds that whole tree set's tree from every input at once.
pub trait Source: Send + Sync {
    /// The whole tree set this source builds, if it builds one.
    fn set(&self) -> Option<&str> {
        None
    }

    /// Whether this source reads the input labelled `label`.
    fn accepts(&self, label: &str) -> bool;

    /// Whether `name`, as a rule's `parse` gives it, names this source.
    fn named(&self, _name: &str) -> bool {
        false
    }

    /// Reads the source's settings from the compiled pipeline.
    fn load(&mut self, _settings: Settings<'_>) -> Result<(), Error> {
        Ok(())
    }

    /// The tree of `inputs`, within `config` and `budget`, and the cap that
    /// cut it short, if one did.
    fn build(
        &self,
        inputs: &[Input<'_>],
        symbols: &Symbols,
        config: &Config,
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed>;
}

/// The client's hooks into a run; every hook does nothing unless the client
/// says otherwise.
pub trait Frontend: Send + Sync {
    /// Runs on a group of trees once it freezes, before the per-tree phases
    /// that read frozen trees.
    fn frozen(&self, _group: &mut [Tree], _lang: &Symbols) {}
}

impl Frontend for () {}

/// The data a source's rule set declares, by name.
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
    pub symbols: Symbols,
    /// Per tree set, the source that builds its trees; none for the set
    /// inputs parse into.
    pub(crate) sets: Vec<Option<Box<dyn Source>>>,
    /// The rule set of the trees of whole sets: the modules of every scope
    /// the reading sources run.
    pub(crate) whole_rules: usize,
    pub config: Config,
    pub(crate) pipeline: Pipeline,
    pub(crate) observer: crate::observe::Active,
    pub(crate) frontend: Box<dyn Frontend>,
    /// A hash of the rule sources, so a snapshot is read only by the
    /// program that wrote it.
    pub program_hash: u64,
}

/// A source, the rules the trees it builds run, and whether it reads inputs
/// itself or only builds what rules hand it.
pub(crate) struct Mounted {
    pub(crate) source: Box<dyn Source>,
    pub(crate) rules: usize,
    reads: bool,
}

/// The YAML an engine compiles: pipeline.yaml and every rule module, by path.
#[derive(Clone, Copy)]
pub struct PipelineSource {
    pub pipeline: &'static str,
    pub modules: &'static [(&'static str, &'static str)],
}

/// How an engine is put together: its sources, each with the scope whose
/// modules its trees run, the rules, the native modules, the configuration,
/// and the interner it compiles into. The first per-input source reads what
/// no other does.
pub struct EngineBuilder {
    sources: Vec<(Box<dyn Source>, Option<&'static str>, bool)>,
    rules: Option<PipelineSource>,
    modules: Vec<Registration>,
    config: Config,
    symbols: Option<Symbols>,
    frontend: Box<dyn Frontend>,
}

impl EngineBuilder {
    pub fn frontend(mut self, frontend: Box<dyn Frontend>) -> Self {
        self.frontend = frontend;
        self
    }

    /// Adds a source whose trees run the modules that apply to `scope`.
    pub fn source(mut self, source: Box<dyn Source>, scope: Option<&'static str>) -> Self {
        self.sources.push((source, scope, true));
        self
    }

    /// Adds a source that reads no inputs itself: rules parse nodes with it,
    /// and its trees run the modules that apply to `scope`.
    pub fn embedded(mut self, source: Box<dyn Source>, scope: Option<&'static str>) -> Self {
        self.sources.push((source, scope, false));
        self
    }

    pub fn rules(mut self, rules: PipelineSource) -> Self {
        self.rules = Some(rules);
        self
    }

    /// Mounts native module `M`; modules number in the order they mount.
    pub fn module<M: Module>(mut self) -> Self {
        self.modules.push(register::<M>());
        self
    }

    /// Unlimited unless given.
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// An existing interner, so ids in a graph restored from a snapshot and
    /// ids in the rules agree; a fresh one unless given.
    pub fn symbols(mut self, symbols: Symbols) -> Self {
        self.symbols = Some(symbols);
        self
    }

    /// Compiles the rules against the mounted modules; sources that share a
    /// rule set share its compiled rules.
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
            .build(self.modules)?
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
            pipeline,
            sets,
            whole_rules,
            symbols,
            config: self.config,
            observer: crate::observe::active(group.unwrap_or("")),
            frontend: self.frontend,
            program_hash: hash,
        })
    }
}

impl Engine {
    pub fn name(&self, id: crate::Id<crate::Entry>) -> &str {
        self.pipeline.registry.function(id).name
    }

    /// The row shapes the program declares, by id.
    pub fn row_shapes(&self) -> &[crate::RowShape] {
        &self.pipeline.rows
    }

    pub(crate) fn on(&self, e: crate::observe::Event<'_>) {
        crate::observe::Observer::on(&self.observer, e);
    }

    /// Reports `killed` to the observer and hands it back.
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

    /// The tree of one input, built by the source that reads it or the
    /// first per-input source, within `budget`.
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

    /// Whether a per-input source reads `label`.
    pub fn reads(&self, label: &str) -> bool {
        self.mounted_for(label).is_some()
    }

    /// Whether a whole set's source reads the contents of `label`.
    pub fn set_reads(&self, label: &str) -> bool {
        self.sets.iter().flatten().any(|s| s.accepts(label))
    }

    /// The source that builds whole tree set `set`, if it is a whole set.
    pub(crate) fn set_source(&self, set: crate::Id<crate::intern::TreeSet>) -> Option<&dyn Source> {
        self.sets[set.index()].as_deref()
    }

    fn mounted_for(&self, label: &str) -> Option<&Mounted> {
        self.sources
            .iter()
            .find(|m| m.reads && m.source.accepts(label))
    }

    /// The source `name` names, reading inputs or not.
    pub(crate) fn source_named(&self, name: &str) -> Option<&Mounted> {
        self.sources.iter().find(|m| m.source.named(name))
    }

    /// The rules a tree labelled `label` runs: its source's, or the first
    /// source's; sources that share a rule set share an index.
    fn rules_index(&self, label: &str) -> usize {
        self.mounted_for(label).unwrap_or(&self.sources[0]).rules
    }

    /// The rules tree `ti` of `trees` runs: those of the source that built
    /// a mounted tree, its input's, or the whole sets' for a tree of a whole
    /// set.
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
