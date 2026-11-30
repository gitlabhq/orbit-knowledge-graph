//! Compiles pipeline.yaml and the rule files into phases. Every rule is a
//! case whose value is an expression; what a rule writes (edges, rows, tags,
//! trees) is an op in that expression.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};

use super::expr::{Expr, IndexSpec, Scope};
use super::pattern::{self, Slots, Tpl};
use super::program::{
    Cases, Def, Indexer, Match, Part, Pass, Phase, Pipeline, Roles, RowShape, Template, TreeSets,
};
use super::spec::{
    self, DataSpec, Def as DefSpec, DefBody, Pair, Phase as PhaseSpec, Pipeline as PipelineSpec,
    Program, Rewrite, Roles as ModuleSpec, Rules, Section, TableSpec,
};
use super::{FnId, Kind, Registration, Registry, Val, Vals};
use crate::error::LoadError;
use crate::intern::{Lang, TreeSet};
use crate::tree::{EDGE_ATTRIBUTES, EdgeAttribute, EdgeKind};

impl Pipeline {
    /// Reads and compiles the rule files of `sources`.
    pub fn load(
        lang: &Lang,
        sources: &super::read::Sources,
        modules: &'static [Registration],
    ) -> Result<Self, LoadError> {
        Self::build(lang, &super::read::program(sources)?, modules)
    }

    /// Compiles `program` against the mounted `modules`; a tree's rules are
    /// its language's entry in `program.langs`.
    pub fn build(
        lang: &Lang,
        program: &Program,
        modules: &'static [Registration],
    ) -> Result<Self, LoadError> {
        let registry = Registry::new(modules);
        let spec = &program.pipeline;
        for edge in &spec.edges {
            lang.edges.intern(edge);
        }
        let _ = lang.edge_attributes.set(edge_attributes(spec)?);
        let _ = lang.tree_sets.set(declared_tree_sets(spec)?);
        for kind in &spec.kinds {
            lang.vocabulary.intern(kind);
            lang.intern_kind(kind);
        }
        let tree = bind_roles(spec, lang, "tree", crate::tree::TreeKinds::NAMES, &[])?;
        let _ = lang.tree.set(crate::tree::TreeKinds::bound(&tree.kinds));
        let all: std::collections::BTreeSet<&String> = std::iter::once(&program.shared)
            .chain(program.langs.iter().flatten())
            .flat_map(|f| f.data.keys())
            .collect();
        let names: HashMap<String, u16> = all
            .iter()
            .enumerate()
            .map(|(at, &name)| (name.clone(), at as u16))
            .collect();
        let values = data_values(&merged_data(program), &all, lang);
        let enclosing: Vec<u16> = spec.scopes.iter().map(|k| lang.intern_kind(k)).collect();
        let roles = roles(&registry, spec, lang)?;
        let (rows, tables) = tables(&program.shared.tables)?;
        let indexes = RefCell::new(Vec::new());
        let loader = Loader::new(&registry, program, &names, &tables, lang, &indexes)?;
        let (defs, overrides) = loader.defs(program)?;
        let defs: std::sync::Arc<[Def]> = defs.into();
        let hooks = loader.hooks()?;
        let mut phases = spec
            .phases
            .iter()
            .map(|p| {
                let mut phase = compile_phase(&loader, p, program, &defs, &overrides, &hooks)?;
                phase.data = values.clone();
                phase.enclosing = enclosing.clone();
                phase.roles = roles.clone();
                Ok(phase)
            })
            .collect::<Result<Vec<_>, LoadError>>()?;
        let indexers: std::sync::Arc<[Indexer]> = indexers(&loader, program)?.into();
        drop(loader);
        let indexes = indexes.into_inner();
        for phase in &mut phases {
            phase.index_count = indexes.len();
            phase.indexers = indexers.clone();
        }
        let settings = merged_data(program);
        let pipeline = Self {
            registry,
            phases,
            rows,
            settings,
            hooks,
        };
        let (_, rest) = pipeline.split();
        let input = lang.input_set();
        if let Some(late) = rest.iter().find(|p| p.walks.has(input) && p.builds()) {
            return Err(LoadError(format!(
                "phase {} builds files after a phase that reads more than one tree",
                late.name
            )));
        }
        Ok(pipeline)
    }
}

/// Each language's data: the shared values, overridden by its own.
fn merged_data(files: &Program) -> Vec<BTreeMap<String, DataSpec>> {
    files
        .langs
        .iter()
        .map(|file| {
            let mut merged = files.shared.data.clone();
            if let Some(file) = file {
                merged.extend(file.data.clone());
            }
            merged
        })
        .collect()
}

/// Each module's roles, by slot: every role bound, every kind in the vocabulary.
fn roles(registry: &Registry, spec: &PipelineSpec, lang: &Lang) -> Result<Vec<Roles>, LoadError> {
    registry
        .modules
        .iter()
        .map(|module| bind_roles(spec, lang, module.name, module.kinds, module.tags))
        .collect()
}

/// The ids pipeline.yaml binds to one user's kind and tag roles.
fn bind_roles(
    spec: &PipelineSpec,
    lang: &Lang,
    user: &str,
    kinds: &[&str],
    tags: &[&str],
) -> Result<Roles, LoadError> {
    let empty = ModuleSpec::default();
    let bound = spec.modules.get(user).unwrap_or(&empty);
    let pick = |map: &BTreeMap<String, String>, role: &str, what: &str| {
        map.get(role)
            .cloned()
            .ok_or_else(|| LoadError(format!("{user}: {what} role {role} is not bound")))
    };
    let kinds = kinds
        .iter()
        .map(|role| {
            let kind = pick(&bound.kinds, role, "kind")?;
            match spec.kinds.contains(&kind) {
                true => Ok(lang.intern_kind(&kind)),
                false => Err(LoadError(format!(
                    "{user}: kind {kind} is not in pipeline.yaml kinds"
                ))),
            }
        })
        .collect::<Result<_, _>>()?;
    let tags = tags
        .iter()
        .map(|role| Ok(lang.syms.intern(&pick(&bound.tags, role, "tag")?)))
        .collect::<Result<_, LoadError>>()?;
    Ok(Roles { kinds, tags })
}

/// Each language's data values, in `names` order; empty where neither the
/// language nor the shared rules give one.
fn data_values(
    merged: &[BTreeMap<String, DataSpec>],
    names: &std::collections::BTreeSet<&String>,
    lang: &Lang,
) -> Vec<Vec<Vals>> {
    merged
        .iter()
        .map(|data| {
            names
                .iter()
                .map(|&name| {
                    let mut vals = Vals::new();
                    if let Some(spec) = data.get(name) {
                        data_vals(spec, lang, &mut vals);
                    }
                    vals
                })
                .collect()
        })
        .collect()
}

fn data_vals(spec: &DataSpec, lang: &Lang, out: &mut Vals) {
    match spec {
        DataSpec::Bool(b) => out.push(Val::Bool(*b)),
        DataSpec::Num(n) => out.push(Val::Sym(*n)),
        DataSpec::Str(s) => out.push(match lang.vocabulary.lookup(s) {
            0 => Val::Sym(lang.syms.intern(s)),
            _ => Val::Kind(lang.intern_kind(s)),
        }),
        DataSpec::List(items) => items.iter().for_each(|i| data_vals(i, lang, out)),
    }
}

fn data_texts(spec: &DataSpec, out: &mut Vec<String>) {
    match spec {
        DataSpec::Bool(b) => out.push(b.to_string()),
        DataSpec::Num(n) => out.push(n.to_string()),
        DataSpec::Str(s) => out.push(s.clone()),
        DataSpec::List(items) => items.iter().for_each(|i| data_texts(i, out)),
    }
}

/// Whether a phase walks children first, and whether it reruns until its
/// edges stop changing.
fn walk_of(spec: &PhaseSpec) -> Result<(bool, bool), LoadError> {
    let err = |what: &str, value: &str| {
        LoadError(format!("phase {}: unknown {what}: {value}", spec.name))
    };
    let post = match spec.order.as_deref() {
        None => false,
        Some("children_first") => true,
        Some(other) => return Err(err("order", other)),
    };
    let stable = match spec.until.as_deref() {
        None => false,
        Some("stable") => true,
        Some(other) => return Err(err("until", other)),
    };
    Ok((post, stable))
}

fn edge_attributes(spec: &PipelineSpec) -> Result<Vec<EdgeAttribute>, LoadError> {
    if spec.edge_attributes.len() > EDGE_ATTRIBUTES {
        return Err(LoadError(format!(
            "pipeline.yaml declares more than {EDGE_ATTRIBUTES} edge attributes"
        )));
    }
    spec.edge_attributes
        .iter()
        .map(|(name, kind)| {
            let node = match kind.as_str() {
                "node" => true,
                "symbol" => false,
                other => {
                    return Err(LoadError(format!(
                        "edge attribute {name}: unknown type {other}"
                    )));
                }
            };
            Ok(EdgeAttribute {
                name: name.clone(),
                node,
            })
        })
        .collect()
}

fn tree_sets(lang: &Lang, spec: &PhaseSpec, names: &[String]) -> Result<TreeSets, LoadError> {
    let mut sets = TreeSets::default();
    for name in names {
        let set = lang
            .tree_set(name)
            .ok_or_else(|| LoadError(format!("phase {}: unknown tree set: {name}", spec.name)))?;
        sets.0 |= 1 << set;
    }
    Ok(sets)
}

/// The tree sets pipeline.yaml declares; exactly one is per file.
fn declared_tree_sets(spec: &PipelineSpec) -> Result<Vec<TreeSet>, LoadError> {
    let sets = spec
        .tree_sets
        .iter()
        .map(|(name, kind)| match kind.as_str() {
            "per_file" | "whole" => Ok(TreeSet {
                name: name.clone(),
                per_file: kind == "per_file",
            }),
            other => Err(LoadError(format!("tree set {name}: unknown kind {other}"))),
        })
        .collect::<Result<Vec<_>, _>>()?;
    match sets.iter().filter(|s| s.per_file).count() {
        1 => Ok(sets),
        _ => Err(LoadError(
            "pipeline.yaml declares one per_file tree set".into(),
        )),
    }
}

fn check_walks(phase: &Phase) -> Result<(), LoadError> {
    let err = |why: &str| Err(LoadError(format!("phase {}: {why}", phase.name)));
    let writes = phase.builds() || phase.passes.iter().any(|p| !p.tag_keys.is_empty());
    match (phase.walks.iter().count(), phase.shared(), writes) {
        (0, _, _) => err("walks no trees"),
        (_, true, true) => err("writes trees that its other walks read"),
        (2.., false, _) => err("writes trees, so it walks one tree set"),
        _ if phase.builds() && phase.reads != TreeSets::default() => {
            err("builds trees, so it reads no other tree set")
        }
        _ => Ok(()),
    }
}

fn compile_phase(
    loader: &Loader,
    spec: &PhaseSpec,
    files: &Program,
    defs: &std::sync::Arc<[Def]>,
    overrides: &[HashMap<FnId, FnId>],
    hooks: &[Vec<FnId>],
) -> Result<Phase, LoadError> {
    let registry = loader.registry;
    let (post, until_stable) = walk_of(spec)?;
    let defines = loader.defines(spec)?;
    let none = Vec::new();
    let shared = files.shared.phases.get(&spec.name).unwrap_or(&none);
    let langs: Vec<&Vec<Section>> = files
        .langs
        .iter()
        .map(|f| {
            f.as_ref()
                .and_then(|f| f.phases.get(&spec.name))
                .unwrap_or(&none)
        })
        .collect();
    let grouped = shared
        .iter()
        .chain(langs.iter().copied().flatten())
        .map(|s| matches!(s.rules, Rules::Group(_)));
    let grouped = match grouped.clone().all(|g| g) {
        true => true,
        false if grouped.clone().any(|g| g) => {
            return Err(LoadError(format!(
                "phase {}: a phase's sections are all groups or all passes",
                spec.name
            )));
        }
        false => false,
    };
    let (passes, by_lang, region_by_lang) = match grouped {
        false => {
            let mut passes = Vec::new();
            let (mut by_lang, mut regions) = (Vec::new(), Vec::new());
            for (at, own) in langs.iter().enumerate() {
                let (mut mine, mut inside) = (Vec::new(), Vec::new());
                for stage in own.iter().chain(shared) {
                    let list = if stage.before_regions {
                        &mut inside
                    } else {
                        &mut mine
                    };
                    list.push(passes.len() as u16);
                    passes.push(loader.stage(stage, at as u8, post)?);
                }
                by_lang.push(mine);
                regions.push(inside);
            }
            (passes, by_lang, regions)
        }
        true => {
            let pass = loader.groups(shared, &langs, post)?;
            (
                vec![pass],
                vec![vec![0]; langs.len()],
                vec![Vec::new(); langs.len()],
            )
        }
    };
    let shadows = shadows(&defines, overrides);
    let (deps, modules, reached) = reach(registry, defs, &shadows, hooks, &passes);
    for (name, _) in &loader.phased {
        let id = registry.def_id(loader.defs[name].0);
        if reached[usize::from(id.0)] && !defines.contains_key(&id) {
            return Err(LoadError(format!(
                "phase {}: its rules call {name}, which the phase does not define",
                spec.name
            )));
        }
    }
    let label = spec
        .budget
        .label
        .clone()
        .unwrap_or_else(|| spec.name.clone());
    Ok(Phase {
        name: spec.name.clone(),
        label: Box::leak(label.into_boxed_str()),
        budget: spec.budget.clone(),
        walks: tree_sets(loader.lang, spec, &spec.walks)?,
        reads: tree_sets(loader.lang, spec, &spec.reads)?,
        input: loader.lang.input_set(),
        until_stable,
        modules,
        data: Vec::new(),
        defs: defs.clone(),
        deps,
        shadows,
        index_count: 0,
        enclosing: Vec::new(),
        roles: Vec::new(),
        indexers: Vec::new().into(),
        passes,
        by_lang,
        region_by_lang,
    })
    .and_then(|phase| check_walks(&phase).map(|()| phase))
}

/// Per language, then for trees of no language: each redefined definition's
/// redefinition, and each definition the phase defines, by the language's
/// own redefinition of it where the language has one.
fn shadows(
    binds: &HashMap<FnId, FnId>,
    overrides: &[HashMap<FnId, FnId>],
) -> Vec<HashMap<FnId, FnId>> {
    let none = HashMap::new();
    overrides
        .iter()
        .chain(std::iter::once(&none))
        .map(|own| {
            let mut shadow = own.clone();
            shadow.extend(
                binds
                    .iter()
                    .map(|(&of, &to)| (of, own.get(&to).copied().unwrap_or(to))),
            );
            shadow
        })
        .collect()
}

/// Per function, the module states it can read through its calls and
/// shadows; the modules the phase's passes reach, in slot order; and which
/// functions they reach.
fn reach(
    registry: &Registry,
    defs: &[Def],
    shadows: &[HashMap<FnId, FnId>],
    hooks: &[Vec<FnId>],
    passes: &[Pass],
) -> (Vec<u64>, Vec<u8>, Vec<bool>) {
    let count = registry.len() + defs.len();
    let mut calls: Vec<Vec<FnId>> = vec![Vec::new(); count];
    for (at, def) in defs.iter().enumerate() {
        def.calls(&mut |c| calls[registry.len() + at].push(c));
    }
    for (at, f) in registry.table.iter().enumerate() {
        calls[at].extend(&hooks[usize::from(f.slot)]);
    }
    for (&of, &to) in shadows.iter().flatten() {
        calls[usize::from(of.0)].push(to);
    }
    let mut reach: Vec<(u64, u64)> = (0..count)
        .map(|at| match registry.table.get(at) {
            Some(f) => {
                let bit = 1u64 << f.slot;
                (bit, if f.kind == Kind::Flow { bit } else { 0 })
            }
            _ => (0, 0),
        })
        .collect();
    loop {
        let mut changed = false;
        for at in 0..count {
            let found = calls[at].iter().fold(reach[at], |(any, flow), c| {
                let (a, f) = reach[usize::from(c.0)];
                (any | a, flow | f)
            });
            if found != reach[at] {
                reach[at] = found;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    let mut used = 0u64;
    let mut reached = vec![false; count];
    let mut todo = Vec::new();
    for pass in passes {
        pass.cases.calls(&mut |c| {
            used |= reach[usize::from(c.0)].0;
            todo.push(c);
        });
    }
    while let Some(c) = todo.pop() {
        if !std::mem::replace(&mut reached[usize::from(c.0)], true) {
            todo.extend(&calls[usize::from(c.0)]);
        }
    }
    let modules = (0..registry.modules.len() as u8)
        .filter(|&slot| used & (1 << slot) != 0)
        .collect();
    (
        reach.into_iter().map(|(_, flow)| flow).collect(),
        modules,
        reached,
    )
}

/// Every declared index, compiled for every language. Compiling a key can
/// declare no further index.
fn indexers(loader: &Loader, files: &Program) -> Result<Vec<Indexer>, LoadError> {
    let indexes = loader.indexes.borrow().clone();
    let mut out = Vec::new();
    for (id, index) in indexes.iter().enumerate() {
        let (pattern, key) = &index.label;
        let owners: Vec<Option<u8>> = match index.pattern.reads_data() {
            true => (0..files.langs.len()).map(|at| Some(at as u8)).collect(),
            false => vec![None],
        };
        for owner in owners {
            let (at, _) = loader
                .matcher(&index.pattern, None, pattern, owner, &[])
                .map_err(|e| LoadError(format!("index {pattern}: {}", e.0)))?;
            let key_expr = match &index.key {
                Some(key) => loader
                    .scope(&RefCell::new(at.slots.clone()), false, None, index.lang)
                    .expr(key)
                    .map_err(|e| LoadError(format!("index {pattern}: {}", e.0)))?,
                None if at.slots.len() > 1 => Expr::Var(1),
                None => Expr::Var(0),
            };
            out.push(Indexer {
                at,
                id: id as u32,
                key: key_expr,
                label: format!("{pattern} by {}", key.as_deref().unwrap_or("$1")).into(),
            });
        }
    }
    Ok(out)
}

/// What compiling one phase's rules reads: the modules, the shared
/// definitions and data, and the declared indexes and row shapes the rules
/// add to.
struct Loader<'a> {
    registry: &'a Registry,
    modules: Vec<String>,
    names: &'a HashMap<String, u16>,
    defs: HashMap<String, (u16, usize)>,
    /// The definitions only phases give, and their arity.
    phased: Vec<(String, usize)>,
    locals: Vec<HashMap<String, (u16, usize)>>,
    data: &'a BTreeMap<String, DataSpec>,
    lang_data: Vec<BTreeMap<String, DataSpec>>,
    lang: &'a Lang,
    indexes: &'a RefCell<Vec<IndexSpec>>,
    tables: &'a Tables,
}

impl<'a> Loader<'a> {
    fn new(
        registry: &'a Registry,
        files: &'a Program,
        names: &'a HashMap<String, u16>,
        tables: &'a Tables,
        lang: &'a Lang,
        indexes: &'a RefCell<Vec<IndexSpec>>,
    ) -> Result<Self, LoadError> {
        let mut defs = HashMap::new();
        for (at, d) in files.shared.defs.iter().enumerate() {
            if defs
                .insert(d.name.clone(), (at as u16, d.params.len()))
                .is_some()
            {
                return Err(LoadError(format!("{}: define {} twice", d.origin, d.name)));
            }
        }
        let mut next = files.shared.defs.len();
        let mut phased = Vec::new();
        for phase in &files.pipeline.phases {
            for (name, to) in &phase.define {
                if defs.contains_key(name) {
                    continue;
                }
                let arity = match &to.module {
                    Some(module) => registry
                        .lookup(module, &to.name)
                        .map(|id| registry.function(id).sig.len()),
                    None => defs.get(&to.name).map(|&(_, arity)| arity),
                };
                let arity = arity.ok_or_else(|| {
                    LoadError(format!(
                        "phase {}: define {name}: no function {}",
                        phase.name, to.name
                    ))
                })?;
                defs.insert(name.clone(), (next as u16, arity));
                phased.push((name.clone(), arity));
                next += 1;
            }
        }
        let mut locals = Vec::new();
        for file in &files.langs {
            let mut own = HashMap::new();
            for d in file.iter().flat_map(|f| &f.defs) {
                let id = (next as u16, d.params.len());
                if !defs.contains_key(&d.name) && own.insert(d.name.clone(), id).is_some() {
                    return Err(LoadError(format!("{}: define {} twice", d.origin, d.name)));
                }
                next += 1;
            }
            locals.push(own);
        }
        Ok(Self {
            registry,
            modules: registry.modules.iter().map(|m| m.name.to_owned()).collect(),
            names,
            defs,
            phased,
            locals,
            data: &files.shared.data,
            lang_data: merged_data(files),
            lang,
            indexes,
            tables,
        })
    }

    /// The definitions a phase gives: each to the function it names.
    fn defines(&self, spec: &PhaseSpec) -> Result<HashMap<FnId, FnId>, LoadError> {
        let registry = self.registry;
        let mut defines = HashMap::new();
        for (name, to) in &spec.define {
            let err = |why: String| LoadError(format!("phase {}: define {name}: {why}", spec.name));
            let (def, arity) = self.defs[name];
            let (target, takes) = match &to.module {
                Some(module) => {
                    let id = registry
                        .lookup(module, &to.name)
                        .ok_or_else(|| err(format!("no function {module}.{}", to.name)))?;
                    if registry.function(id).kind == Kind::Effect {
                        return Err(err(format!("{module}.{} has effects", to.name)));
                    }
                    (id, registry.function(id).sig.len())
                }
                None => {
                    let &(at, takes) = self
                        .defs
                        .get(&to.name)
                        .ok_or_else(|| err(format!("no definition {}", to.name)))?;
                    (registry.def_id(at), takes)
                }
            };
            if takes != arity {
                return Err(err(format!(
                    "{name} takes {arity} arguments, {} takes {takes}",
                    to.name
                )));
            }
            defines.insert(registry.def_id(def), target);
        }
        Ok(defines)
    }

    /// Per module, the shared definitions its `DEFS` name.
    fn hooks(&self) -> Result<Vec<Vec<FnId>>, LoadError> {
        self.registry
            .modules
            .iter()
            .map(|m| {
                m.defs
                    .iter()
                    .map(|name| match self.defs.get(*name) {
                        Some(&(at, _)) => Ok(self.registry.def_id(at)),
                        None => Err(LoadError(format!(
                            "module {} calls the definition {name}, which no rule file defines",
                            m.name
                        ))),
                    })
                    .collect()
            })
            .collect()
    }

    fn scope<'s>(
        &'s self,
        slots: &'s RefCell<Slots>,
        effects: bool,
        shared: Option<(u16, usize)>,
        lang: Option<u8>,
    ) -> Scope<'s> {
        Scope {
            slots,
            modules: &self.modules,
            registry: self.registry,
            lang: self.lang,
            data: self.names,
            defs: &self.defs,
            locals: &self.locals,
            owner: lang,
            indexes: self.indexes,
            tables: self.tables,
            effects,
            shared,
        }
    }

    /// A call to one of the core module's functions.
    fn core(&self, name: &str, args: Vec<Expr>) -> Expr {
        let id = self
            .registry
            .lookup("core", name)
            .expect("the core module declares the rule writes");
        Expr::Call {
            f: id,
            direct: false,
            args: args.into(),
        }
    }

    fn edge_step(
        &self,
        kind: &str,
        lacking: Option<&str>,
    ) -> Result<(EdgeKind, Option<u8>), LoadError> {
        let edge = self
            .lang
            .edge_kind(kind)
            .ok_or_else(|| LoadError(format!("edge kind {kind} is not in pipeline.yaml edges")))?;
        let lacking = lacking
            .map(|name| {
                self.lang
                    .edge_attribute(name)
                    .filter(|&slot| !self.lang.edge_attributes()[slot].node)
                    .map(|slot| slot as u8)
                    .ok_or_else(|| LoadError(format!("{name} is not a symbol edge attribute")))
            })
            .transpose()?;
        Ok((edge, lacking))
    }

    /// A pattern and its guard.
    fn matcher(
        &self,
        pattern: &spec::Pattern,
        when: Option<&spec::Expr>,
        src: &str,
        lang: Option<u8>,
        params: &[String],
    ) -> Result<(Match, Option<Expr>), LoadError> {
        let mut slots = Slots::params(params);
        let values = match lang {
            Some(l) => &self.lang_data[usize::from(l)],
            None => self.data,
        };
        let data = |name: &str| {
            let spec = values.get(name);
            if spec.is_none() && !self.names.contains_key(name) {
                return None;
            }
            let mut out = Vec::new();
            spec.iter().for_each(|spec| data_texts(spec, &mut out));
            Some(out)
        };
        let pat = pattern::pattern(pattern, &mut slots, self.lang, &data)?;
        let (depth, filter) = pattern::anchor_kinds(&pat)
            .ok_or_else(|| LoadError("must match a node kind or capture $ROOT".into()))?;
        let kinds = match filter.kinds.is_empty() || filter.negate {
            true => vec![0],
            false => filter.kinds.clone(),
        };
        let guard = when
            .map(|w| {
                self.scope(&RefCell::new(slots.clone()), true, None, lang)
                    .expr(w)
            })
            .transpose()?;
        let m = Match {
            src: src.into(),
            pat,
            depth,
            kinds,
            slots,
            lang,
            edge: None,
        };
        Ok((m, guard))
    }

    /// A rule's pattern and guard; a rule of a stage or group has a pattern
    /// and no edge step unless `steps`.
    fn rule(
        &self,
        rule: &spec::Rule,
        lang: Option<u8>,
        steps: bool,
    ) -> Result<(Match, Option<Expr>), LoadError> {
        let pattern = rule
            .pattern
            .as_ref()
            .ok_or_else(|| LoadError("`_` matches only in a definition".into()))?;
        if rule.step.is_some() && !steps {
            return Err(LoadError("only a group rule follows edges".into()));
        }
        self.matcher(pattern, rule.when.as_ref(), &rule.src, lang, &[])
    }

    /// The shared definitions, then each language's own, in the order
    /// `new` numbered them; and per language, which shared definition its
    /// own replaces.
    fn defs(&self, files: &Program) -> Result<(Vec<Def>, Vec<HashMap<FnId, FnId>>), LoadError> {
        let mut defs = Vec::new();
        for d in &files.shared.defs {
            defs.push(self.def(d, None, None)?);
        }
        for (name, arity) in &self.phased {
            defs.push(Def {
                name: name.as_str().into(),
                cases: Cases::new(Vec::new(), Vec::new()),
                slots: (*arity).max(1),
            });
        }
        let mut overrides = Vec::new();
        for (at, file) in files.langs.iter().enumerate() {
            let mut own = HashMap::new();
            for d in file.iter().flat_map(|f| &f.defs) {
                let Some(&(shared, arity)) = self.defs.get(&d.name) else {
                    defs.push(self.def(d, Some(at as u8), None)?);
                    continue;
                };
                if arity != d.params.len() {
                    return Err(LoadError(format!(
                        "{}: define {} takes {arity} parameters",
                        d.origin, d.name
                    )));
                }
                defs.push(self.def(d, Some(at as u8), Some((shared, arity)))?);
                own.insert(
                    self.registry.def_id(shared),
                    self.registry.def_id((defs.len() - 1) as u16),
                );
            }
            overrides.push(own);
        }
        Ok((defs, overrides))
    }

    fn def(
        &self,
        d: &DefSpec,
        lang: Option<u8>,
        shared: Option<(u16, usize)>,
    ) -> Result<Def, LoadError> {
        let at = |e: LoadError| LoadError(format!("{}: define {}: {}", d.origin, d.name, e.0));
        let name: Box<str> = match lang {
            Some(_) => format!("{} ({})", d.name, d.origin).into(),
            None => d.name.clone().into(),
        };
        let (cases, slots) = match &d.body {
            DefBody::Expr(e) => {
                let cell = RefCell::new(Slots::params(&d.params));
                let expr = self.scope(&cell, false, shared, lang).expr(e).map_err(at)?;
                let slots = cell.borrow().len();
                (
                    Cases::new(vec![(0, (None, None, expr))], vec![false]),
                    slots.max(1),
                )
            }
            DefBody::Cases(cases) => {
                let mut compiled = Vec::new();
                let mut slots = d.params.len().max(1);
                for (rule, value) in cases {
                    let at = |e: LoadError| at(LoadError(format!("{:?}: {}", rule.src, e.0)));
                    if rule.step.is_some() {
                        return Err(at(LoadError("only a group rule follows edges".into())));
                    }
                    let reads_data = rule.pattern.as_ref().is_some_and(|p| p.reads_data());
                    let owners: Vec<Option<u8>> = match (lang, reads_data) {
                        (None, true) => (0..self.lang_data.len()).map(|l| Some(l as u8)).collect(),
                        (lang, _) => vec![lang],
                    };
                    for owner in owners {
                        let (m, own) = match &rule.pattern {
                            None => (None, Slots::params(&d.params)),
                            Some(pattern) => {
                                let (m, _) = self
                                    .matcher(pattern, None, &rule.src, owner, &d.params)
                                    .map_err(at)?;
                                let own = m.slots.clone();
                                (Some(m), own)
                            }
                        };
                        let cell = RefCell::new(own);
                        let scope = self.scope(&cell, false, shared, lang);
                        let guard = rule
                            .when
                            .as_ref()
                            .map(|w| scope.expr(w))
                            .transpose()
                            .map_err(at)?;
                        let value = scope.expr(value).map_err(at)?;
                        slots = slots.max(cell.borrow().len());
                        compiled.push((0, (m, guard, value)));
                    }
                }
                let stops = vec![false; compiled.len()];
                (Cases::new(compiled, stops), slots)
            }
        };
        Ok(Def { name, cases, slots })
    }

    /// A stage of rewrites as a pass: every rule its own group, a replacing
    /// rule stopping its node. Rewrites run children first.
    fn stage(&self, spec: &Section, lang: u8, post: bool) -> Result<Pass, LoadError> {
        let Rules::Rewrites(pairs) = &spec.rules else {
            unreachable!("a phase of groups compiles them as one pass");
        };
        let mut cases = Vec::new();
        let mut stops = Vec::new();
        let mut templates = Vec::new();
        let mut tag_keys = Vec::new();
        let mut slots = 1;
        cancelled_tags(spec, pairs)?;
        for (at, pair) in pairs.iter().enumerate() {
            let err = |e: LoadError| {
                LoadError(format!(
                    "{}: {:?}: {:?}: {}",
                    pair.origin, pair.rule.src, pair.text, e.0
                ))
            };
            let (m, guard) = self.rule(&pair.rule, Some(lang), false).map_err(err)?;
            let cell = RefCell::new(m.slots.clone());
            let built = templates.len();
            let value = self
                .rewrite(
                    &pair.value,
                    &m,
                    at as u16,
                    &cell,
                    &mut templates,
                    &mut tag_keys,
                )
                .map_err(err)?;
            let made = &templates[built..];
            if spec.repeat && made.iter().any(|t| !t.replace) {
                return Err(err(LoadError("a repeat stage cannot append".into())));
            }
            stops.push(made.iter().any(|t| t.replace));
            slots = slots.max(cell.borrow().len());
            cases.push((at as u16, (Some(m), guard, value)));
        }
        Ok(Pass {
            cases: Cases::new(cases, stops),
            slots,
            templates,
            post,
            repeat: spec.repeat,
            tag_keys,
        })
    }

    /// A rewrite's value: an expression, or a `build` per template and a
    /// `tag` per note not set on a replacing build.
    fn rewrite(
        &self,
        value: &Rewrite,
        m: &Match,
        case: u16,
        slots: &RefCell<Slots>,
        templates: &mut Vec<Template>,
        tag_keys: &mut Vec<u32>,
    ) -> Result<Expr, LoadError> {
        let (append, tpls, unique, notes) = match value {
            Rewrite::Expr(e) => return self.scope(slots, true, None, m.lang).expr(e),
            Rewrite::Build {
                append,
                templates,
                unique,
                notes,
            } => (*append, templates, unique, notes),
        };
        let replace = !append && !tpls.is_empty();
        let scope = self.scope(slots, false, None, m.lang);
        let mut text = |e: &spec::Expr| scope.expr(e);
        let tpls: Vec<Tpl<Expr>> = tpls
            .iter()
            .map(|t| pattern::template(t, &m.slots, self.lang, &mut text))
            .collect::<Result<_, _>>()?;
        let mut tag_on = None;
        let mut tags = Vec::new();
        for note in notes {
            if let Some(kind) = &note.on {
                let kind = self.lang.intern_kind(kind);
                if tag_on.replace(kind).is_some_and(|k| k != kind) {
                    return Err(LoadError("tags go on one kind".into()));
                }
            }
            let val = match &note.value {
                spec::NoteValue::Expr(e) => scope.expr(e)?,
                spec::NoteValue::Text(t) => Expr::Lit(Val::Sym(self.lang.syms.intern(t))),
            };
            let key = self.lang.syms.intern(&note.key);
            tag_keys.push(key);
            tags.push((key, val));
        }
        let mut unique = unique
            .as_ref()
            .map(|p| {
                let mut slots = Slots::new();
                let pat = pattern::pattern(p, &mut slots, self.lang, &|_| None)?;
                let (depth, kind) = pattern::anchor(&pat)
                    .ok_or_else(|| LoadError("unique anchors at no kind".into()))?;
                Ok::<_, LoadError>((pat, depth, kind, slots.len()))
            })
            .transpose()?;
        let mut writes = Vec::new();
        if !replace {
            for (key, val) in tags.drain(..) {
                let on = u32::from(tag_on.unwrap_or(0));
                writes.push(self.core("set_tag", vec![number(key), number(on), Expr::Var(0), val]));
            }
        }
        for tpl in tpls {
            let mut args = vec![number(templates.len() as u32), Expr::Var(0)];
            args.extend(tags.iter().map(|(_, val)| val.clone()));
            args.extend(tpl.texts().into_iter().cloned());
            writes.push(self.core("build", args));
            templates.push(Template {
                case,
                tpl,
                replace,
                unique: unique.take(),
                tags: tags.iter().map(|(key, _)| *key).collect(),
                tag_on,
            });
        }
        Ok(union(writes))
    }

    /// A phase of groups as one pass: a language's rules in a group before
    /// the shared ones, and a shared pattern reading `%data` compiles once
    /// per language.
    fn groups(
        &self,
        shared: &[Section],
        langs: &[&Vec<Section>],
        post: bool,
    ) -> Result<Pass, LoadError> {
        let mut groups: Vec<(&str, Vec<_>)> = Vec::new();
        let staged = langs
            .iter()
            .enumerate()
            .flat_map(|(at, own)| own.iter().map(move |s| (s, Some(at as u8))))
            .chain(shared.iter().map(|s| (s, None)));
        for (section, owner) in staged {
            let Rules::Group(pairs) = &section.rules else {
                unreachable!("a phase of groups holds only groups");
            };
            let at = match groups.iter().position(|(g, _)| *g == section.name) {
                Some(at) => at,
                None => {
                    groups.push((&section.name, Vec::new()));
                    groups.len() - 1
                }
            };
            groups[at].1.extend(pairs.iter().map(|p| (owner, p)));
        }
        let mut cases = Vec::new();
        let mut slots = 1;
        for (group, (_, pairs)) in groups.into_iter().enumerate() {
            for (owner, pair) in pairs {
                let reads_data = pair.rule.pattern.as_ref().is_some_and(|p| p.reads_data());
                let owners: Vec<Option<u8>> = match (owner, reads_data) {
                    (None, true) => (0..langs.len()).map(|at| Some(at as u8)).collect(),
                    (owner, _) => vec![owner],
                };
                for owner in owners {
                    let err = |e: LoadError| {
                        LoadError(format!(
                            "{}: {:?}: {:?}: {}",
                            pair.origin, pair.rule.src, pair.text, e.0
                        ))
                    };
                    let (mut m, guard) = self.rule(&pair.rule, owner, true).map_err(err)?;
                    let cell = RefCell::new(m.slots.clone());
                    let step = pair
                        .rule
                        .step
                        .as_ref()
                        .map(|step| {
                            let edge = self.edge_step(&step.kind, step.lacking.as_deref())?;
                            Ok::<_, LoadError>((edge, cell.borrow_mut().slot(&step.target)))
                        })
                        .transpose()
                        .map_err(err)?;
                    let mut value = self.group_value(&pair.value, &cell, owner).map_err(err)?;
                    if let Some(((kind, lacking), target)) = step {
                        m.edge = Some((kind, lacking));
                        let edges = Box::new(Expr::Edges(kind, lacking));
                        value = Expr::Every(edges, target, Box::new(value));
                    }
                    slots = slots.max(cell.borrow().len());
                    cases.push((group as u16, (Some(m), guard, value)));
                }
            }
        }
        let stops = vec![false; cases.len()];
        Ok(Pass {
            cases: Cases::new(cases, stops),
            slots,
            templates: Vec::new(),
            post,
            repeat: false,
            tag_keys: Vec::new(),
        })
    }

    /// An edge's write: from the innermost scope above the node unless it
    /// names `from`.
    fn edge(
        &self,
        edge: &'a spec::Edge,
        slots: &RefCell<Slots>,
        lang: Option<u8>,
    ) -> Result<Expr, LoadError> {
        let kind = self.lang.edge_kind(&edge.kind).ok_or_else(|| {
            LoadError(format!(
                "edge kind {} is not in pipeline.yaml edges",
                edge.kind
            ))
        })?;
        let declared = self.lang.edge_attributes();
        let mut attrs: Vec<Option<&spec::Expr>> = vec![None; declared.len()];
        for (name, value) in &edge.attributes {
            let slot = self
                .lang
                .edge_attribute(name)
                .ok_or_else(|| LoadError(format!("unknown edge field {name}")))?;
            attrs[slot] = Some(value);
        }
        let scope = self.scope(slots, true, None, lang);
        let to = scope.expr(&edge.to)?;
        let from = match &edge.from {
            Some(f) => scope.expr(f)?,
            None => self.core("scope", vec![Expr::Var(0)]),
        };
        let literal = |e: &'a spec::Expr| match e {
            spec::Expr::Name(name) if name.chars().all(|c| c.is_ascii_lowercase() || c == '_') => {
                Some(name.as_str())
            }
            _ => None,
        };
        let per_target = declared.iter().zip(&attrs).any(|(attribute, value)| {
            !attribute.node && value.is_some_and(|v| literal(v).is_none())
        });
        let target = per_target.then(|| slots.borrow_mut().slot("TARGET"));
        let mut values = Vec::with_capacity(declared.len());
        for (attribute, value) in declared.iter().zip(attrs) {
            values.push(match value.map(|v| (v, literal(v))) {
                None => Expr::Empty,
                Some((_, Some(name))) if !attribute.node => {
                    Expr::Lit(Val::Sym(self.lang.syms.intern(name)))
                }
                Some((value, _)) => scope.expr(value)?,
            });
        }
        let kind = number(u32::from(kind.0));
        let Some(slot) = target else {
            let args = [kind, from, to].into_iter().chain(values).collect();
            return Ok(self.core("edge", args));
        };
        let args = [kind, from, Expr::Var(slot)]
            .into_iter()
            .chain(values)
            .collect();
        Ok(Expr::Every(
            Box::new(to),
            slot,
            Box::new(self.core("edge", args)),
        ))
    }

    /// A group rule's value: the union of its expressions or edges.
    fn group_value(
        &self,
        value: &spec::Value,
        slots: &RefCell<Slots>,
        lang: Option<u8>,
    ) -> Result<Expr, LoadError> {
        let parts = match value {
            spec::Value::Edges(edges) => edges
                .iter()
                .map(|e| self.edge(e, slots, lang))
                .collect::<Result<_, _>>()?,
            spec::Value::Exprs(exprs) => {
                let scope = self.scope(slots, true, None, lang);
                exprs
                    .iter()
                    .map(|e| scope.expr(e))
                    .collect::<Result<_, _>>()?
            }
        };
        Ok(union(parts))
    }
}

/// Each row shape's id and value names, by shape name.
type Tables = HashMap<String, (u16, Vec<String>)>;

/// The export's row shapes, in name order, and their names.
fn tables(specs: &BTreeMap<String, TableSpec>) -> Result<(Vec<RowShape>, Tables), LoadError> {
    let mut rows = Vec::new();
    let mut tables = HashMap::new();
    for (name, spec) in specs {
        let missing = |what: &str| LoadError(format!("table {name}: no column {what}"));
        let names: Vec<String> = spec.columns.iter().chain(&spec.keys).cloned().collect();
        let find = |list: &[String], what: &str| {
            list.iter()
                .position(|n| n == what)
                .ok_or_else(|| missing(what))
        };
        let id = match &spec.id {
            None => None,
            Some(id) => {
                let parts = id
                    .parts
                    .iter()
                    .map(|p| {
                        let i = find(&names, p)?;
                        Ok(match i < spec.columns.len() {
                            true => Part::Column(i),
                            false => Part::Value(i),
                        })
                    })
                    .collect::<Result<_, LoadError>>()?;
                Some((id.seed.clone(), parts))
            }
        };
        let expect = spec
            .expect
            .iter()
            .map(|(c, table)| Ok((find(&spec.columns, c)?, table.clone())))
            .collect::<Result<_, LoadError>>()?;
        let follows = spec
            .follows
            .as_deref()
            .map(|c| find(&spec.columns, c))
            .transpose()?;
        tables.insert(name.clone(), (rows.len() as u16, names));
        rows.push(RowShape {
            table: spec.table.clone(),
            columns: spec.columns.clone(),
            id,
            expect,
            follows,
        });
    }
    Ok((rows, tables))
}

/// Fails when a stage sets a tag that a later rule always overwrites: the
/// later rule matches every node of its kind, so an earlier rule anchored at
/// that kind that writes a different value to the same tag never stays,
/// since the last write wins. The general rule belongs first.
fn cancelled_tags(stage: &Section, pairs: &[Pair<Rewrite>]) -> Result<(), LoadError> {
    let notes = |pair: &'_ Pair<Rewrite>| match &pair.value {
        Rewrite::Build { notes, .. } => notes.clone(),
        Rewrite::Expr(_) => Vec::new(),
    };
    for (later, general) in pairs.iter().enumerate() {
        let Some(kind) = general.rule.pattern.as_ref().and_then(bare) else {
            continue;
        };
        if general.rule.when.is_some() {
            continue;
        }
        let overwrites = notes(general);
        for specific in &pairs[..later] {
            if specific.rule.pattern.as_ref().and_then(anchor) != Some(kind) {
                continue;
            }
            for note in notes(specific) {
                let clash = overwrites
                    .iter()
                    .any(|o| o.key == note.key && o.on == note.on && o.value != note.value);
                if clash {
                    return Err(LoadError(format!(
                        "{}: stage {}: {:?} sets #{} on every node {:?} matches, so the earlier \
                         rule's value never stays; put the general rule first",
                        general.origin, stage.name, general.rule.src, note.key, specific.rule.src
                    )));
                }
            }
        }
    }
    Ok(())
}

/// The kind name a pattern is anchored at, as written.
fn anchor(p: &spec::Pattern) -> Option<&str> {
    fn named(test: &Option<spec::Test>) -> Option<&str> {
        match test {
            Some(spec::Test {
                negate: false,
                kinds,
            }) => match kinds.as_slice() {
                [spec::Kind::Name(kind)] => Some(kind.as_str()),
                _ => None,
            },
            _ => None,
        }
    }
    match p {
        spec::Pattern::Node {
            kind: spec::Kind::Name(kind),
            ..
        } => Some(kind),
        spec::Pattern::Cap {
            guard: Some(guard), ..
        } => match &**guard {
            spec::Pattern::Node {
                kind: spec::Kind::Name(kind),
                ..
            } => Some(kind),
            _ => None,
        },
        spec::Pattern::Cap { test, .. } | spec::Pattern::Var { test, .. } => named(test),
        _ => None,
    }
}

/// The kind a pattern that matches every node of it is anchored at.
fn bare(p: &spec::Pattern) -> Option<&str> {
    match p {
        spec::Pattern::Node { items, .. } if !items.is_empty() => None,
        spec::Pattern::Cap {
            guard: Some(guard), ..
        } if !matches!(&**guard, spec::Pattern::Node { items, .. } if items.is_empty()) => None,
        _ => anchor(p),
    }
}

/// One expression for several writes.
fn union(mut parts: Vec<Expr>) -> Expr {
    match parts.len() {
        0 => Expr::Empty,
        1 => parts.pop().unwrap_or(Expr::Empty),
        _ => Expr::Union(parts.into()),
    }
}

fn number(n: u32) -> Expr {
    Expr::Lit(Val::Sym(n))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stage(pairs: &[(&str, &str)]) -> Result<(), LoadError> {
        let pairs: Vec<Pair<Rewrite>> = pairs
            .iter()
            .map(|(rule, value)| Pair {
                rule: super::super::syntax::rule(rule).expect("the rule parses"),
                value: super::super::syntax::rewrite(value).expect("the value parses"),
                origin: "test.yaml".into(),
                text: (*value).into(),
            })
            .collect();
        let section = Section {
            name: "imports".into(),
            repeat: false,
            before_regions: false,
            rules: Rules::Rewrites(pairs.clone()),
        };
        cancelled_tags(&section, &pairs)
    }

    #[test]
    fn a_general_rule_after_a_specific_one_fails_to_load() {
        let specific_first = stage(&[
            ("(__name \"default\")", "#import_type=DefaultImport"),
            ("(__name)", "#import_type=NamedImport"),
        ]);
        let error = specific_first.unwrap_err();
        assert!(
            error.0.contains("put the general rule first"),
            "{}",
            error.0
        );
        let general_first = stage(&[
            ("(__name)", "#import_type=NamedImport"),
            ("(__name \"default\")", "#import_type=DefaultImport"),
        ]);
        assert!(general_first.is_ok());
        let same_value = stage(&[("(__name \"default\")", "#kind=x"), ("(__name)", "#kind=x")]);
        assert!(same_value.is_ok());
    }

    fn load_langs(langs: &[Option<&str>], family: &[usize]) -> Result<Pipeline, LoadError> {
        Pipeline::load(
            &Lang::default(),
            &super::super::read::Sources {
                pipeline: crate::config::PIPELINE,
                rules: crate::config::RULES,
                libs: crate::config::LIBS,
                langs,
                family,
            },
            crate::modules::ALL,
        )
    }

    fn load_error(langs: &[Option<&str>], family: &[usize]) -> String {
        load_langs(langs, family)
            .err()
            .expect("the rules fail to load")
            .0
    }

    const CALLS_LOCAL: &str = "
define:
  shout(ROOT): '$ROOT | file'
  keyed(ROOT): \"select(project, '(__dir)' by shout($ROOT), $ROOT)\"
canonicalize:
  - stage: normalize
    rewrite:
      - '(source_file)': '(__name @$ROOT | shout)'
";

    #[test]
    fn a_language_local_definition_is_callable_from_its_rules_and_select_keys() {
        load_langs(&[Some(CALLS_LOCAL)], &[0]).expect("the local loads");
    }

    #[test]
    fn another_languages_rules_cannot_call_a_local_definition() {
        let other = "
canonicalize:
  - stage: normalize
    rewrite:
      - '(source_file)': '(__name @$ROOT | shout)'
";
        let error = load_error(&[Some(CALLS_LOCAL), Some(other)], &[0, 1]);
        assert!(error.contains("no definition or function"), "{error}");
    }

    #[test]
    fn two_family_members_defining_one_new_name_fail_to_load() {
        let first = "define:\n  shout(ROOT): '$ROOT'\n";
        let second = "define:\n  shout(ROOT): '$ROOT | read'\n";
        let error = load_error(&[Some(first), Some(second)], &[0, 1]);
        assert!(
            error.contains("another family member defines it too"),
            "{error}"
        );
    }

    #[test]
    fn a_local_named_like_a_shared_definition_keeps_the_shared_arity() {
        let redefinition = "define:\n  parent(ROOT, EXTRA): '$ROOT'\n";
        let error = load_error(&[Some(redefinition)], &[0]);
        assert!(error.contains("parent takes 1 parameters"), "{error}");
    }
}
