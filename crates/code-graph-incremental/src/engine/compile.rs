//! Builds phases from a `spec::Program`. Every rule is a case whose value is
//! an expression; what a rule writes (edges, rows, tags, trees) is an op in
//! that expression.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::expr::{Expr, IndexSpec, Scope};
use super::pattern::{self, Shapes, Slots, Tpl};
use super::program::{
    Cases, Def, Indexer, Match, Pass, Phase, Pipeline, Roles, RowShape, Template, TreeSets,
};
use super::spec::{self, DataSpec, DefBody, Line, Pair, Placed, Program, Rewrite, Rules, Section};
use super::{FnId, Kind, Registration, Registry, Val, Vals};
use crate::error::LoadError;
use crate::intern::{Lang, TreeSet};
use crate::tree::{EDGE_ATTRIBUTES, EdgeAttribute, EdgeKind};

type R<T> = Result<T, LoadError>;

fn error(what: impl Into<String>) -> LoadError {
    LoadError(what.into())
}

/// The error of a string's value, after the string: offsets in it index the string.
fn within(src: &str) -> impl Fn(LoadError) -> LoadError + '_ {
    move |e| error(format!("{src:?}: {}", e.0))
}

impl Pipeline {
    /// Compiles `program` against the mounted `modules`; a tree's rules are
    /// its rule set's entry in `program.sets`.
    pub fn build(lang: &Lang, program: &Program, modules: &'static [Registration]) -> R<Self> {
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
        let names: BTreeSet<&String> = std::iter::once(&program.shared)
            .chain(&program.sets)
            .flat_map(|f| f.data.keys())
            .collect();
        let ids: HashMap<String, u16> = names
            .iter()
            .enumerate()
            .map(|(at, &name)| (name.clone(), at as u16))
            .collect();
        let settings: Vec<_> = program.sets.iter().map(|s| s.data.clone()).collect();
        let values = data_values(&settings, &names, lang);
        let enclosing: Vec<u16> = spec.scopes.iter().map(|k| lang.intern_kind(k)).collect();
        let roles = registry
            .modules
            .iter()
            .map(|m| bind_roles(spec, lang, m.name, m.kinds, m.tags))
            .collect::<R<Vec<_>>>()?;
        let mount = registry
            .modules
            .iter()
            .zip(&roles)
            .find(|(m, _)| m.name == "core")
            .map_or(0, |(_, r)| r.kinds[0]);
        let (rows, tables) = row_shapes(&program.shared.rows);
        let indexes = RefCell::new(Vec::new());
        let compiler = Compiler::new(&registry, program, &ids, &settings, &tables, lang, &indexes)?;
        let (defs, overrides) = compiler.defs()?;
        let defs: Arc<[Def]> = defs.into();
        let hooks = compiler.hooks()?;
        let mut phases = spec
            .phases
            .iter()
            .map(|p| compiler.phase(p, &defs, &overrides, &hooks))
            .collect::<R<Vec<_>>>()?;
        let indexers: Arc<[Indexer]> = compiler.indexers()?.into();
        drop(compiler);
        let index_count = indexes.into_inner().len();
        for phase in &mut phases {
            phase.data = values.clone();
            phase.enclosing = enclosing.clone();
            phase.roles = roles.clone();
            phase.index_count = index_count;
            phase.indexers = indexers.clone();
        }
        let pipeline = Self {
            registry,
            phases,
            rows,
            settings,
            hooks,
            mount,
        };
        let (own, rest) = pipeline.split();
        for phases in [own, rest] {
            let at = Pipeline::frozen(phases);
            if let Some(late) = phases[at..].iter().find(|p| p.builds()) {
                return Err(error(format!(
                    "phase {} builds or parses trees after phase {} froze them",
                    late.name, phases[at].name
                )));
            }
        }
        let input = lang.input_set();
        if let Some(late) = rest.iter().find(|p| p.walks.has(input) && p.builds()) {
            return Err(error(format!(
                "phase {} builds files after a phase that reads more than one tree",
                late.name
            )));
        }
        Ok(pipeline)
    }
}

/// The ids pipeline.yaml binds to one user's kind and tag roles.
fn bind_roles(
    spec: &spec::Pipeline,
    lang: &Lang,
    user: &str,
    kinds: &[&str],
    tags: &[&str],
) -> R<Roles> {
    let empty = spec::Roles::default();
    let bound = spec.modules.get(user).unwrap_or(&empty);
    let pick = |map: &BTreeMap<String, String>, role: &str, what: &str| {
        map.get(role)
            .cloned()
            .ok_or_else(|| error(format!("{user}: {what} role {role} is not bound")))
    };
    let kinds = kinds
        .iter()
        .map(|role| {
            let kind = pick(&bound.kinds, role, "kind")?;
            match spec.kinds.contains(&kind) {
                true => Ok(lang.intern_kind(&kind)),
                false => Err(error(format!(
                    "{user}: kind {kind} is not in pipeline.yaml kinds"
                ))),
            }
        })
        .collect::<R<_>>()?;
    let tags = tags
        .iter()
        .map(|role| Ok(lang.syms.intern(&pick(&bound.tags, role, "tag")?)))
        .collect::<R<_>>()?;
    Ok(Roles { kinds, tags })
}

/// Each language's data values, in `names` order; empty where neither the
/// language nor the shared rules give one.
fn data_values(
    merged: &[BTreeMap<String, DataSpec>],
    names: &BTreeSet<&String>,
    lang: &Lang,
) -> Vec<Vec<Vals>> {
    fn vals(spec: &DataSpec, lang: &Lang, out: &mut Vals) {
        match spec {
            DataSpec::Bool(b) => out.push(Val::Bool(*b)),
            DataSpec::Num(n) => out.push(Val::Sym(*n)),
            DataSpec::Str(s) => out.push(match lang.vocabulary.lookup(s) {
                0 => Val::Sym(lang.syms.intern(s)),
                _ => Val::Kind(lang.intern_kind(s)),
            }),
            DataSpec::List(items) => items.iter().for_each(|i| vals(i, lang, out)),
        }
    }
    merged
        .iter()
        .map(|data| {
            names
                .iter()
                .map(|&name| {
                    let mut out = Vals::new();
                    if let Some(spec) = data.get(name) {
                        vals(spec, lang, &mut out);
                    }
                    out
                })
                .collect()
        })
        .collect()
}

fn edge_attributes(spec: &spec::Pipeline) -> R<Vec<EdgeAttribute>> {
    if spec.edge_attributes.len() > EDGE_ATTRIBUTES {
        return Err(error(format!(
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
                    return Err(error(format!(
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

/// The tree sets pipeline.yaml declares; exactly one is per file.
fn declared_tree_sets(spec: &spec::Pipeline) -> R<Vec<TreeSet>> {
    let sets = spec
        .tree_sets
        .iter()
        .map(|(name, kind)| match kind.as_str() {
            "per_file" | "whole" => Ok(TreeSet {
                name: name.clone(),
                per_file: kind == "per_file",
            }),
            other => Err(error(format!("tree set {name}: unknown kind {other}"))),
        })
        .collect::<R<Vec<_>>>()?;
    match sets.iter().filter(|s| s.per_file).count() {
        1 => Ok(sets),
        _ => Err(error("pipeline.yaml declares one per_file tree set")),
    }
}

/// Whether a phase walks children first, and whether it reruns until its
/// edges stop changing.
fn walk_of(spec: &spec::Phase) -> R<(bool, bool)> {
    let unknown =
        |what: &str, value: &str| error(format!("phase {}: unknown {what}: {value}", spec.name));
    let post = match spec.order.as_deref() {
        None => false,
        Some("children_first") => true,
        Some(other) => return Err(unknown("order", other)),
    };
    let stable = match spec.until.as_deref() {
        None => false,
        Some("stable") => true,
        Some(other) => return Err(unknown("until", other)),
    };
    Ok((post, stable))
}

fn tree_sets(lang: &Lang, spec: &spec::Phase, names: &[String]) -> R<TreeSets> {
    let mut sets = TreeSets::default();
    for name in names {
        let set = lang
            .tree_set(name)
            .ok_or_else(|| error(format!("phase {}: unknown tree set: {name}", spec.name)))?;
        sets.0 |= 1 << set;
    }
    Ok(sets)
}

fn check_walks(phase: &Phase) -> R<()> {
    let fail = |why: &str| Err(error(format!("phase {}: {why}", phase.name)));
    let writes = phase.builds() || phase.passes.iter().any(|p| !p.tag_keys.is_empty());
    match (phase.walks.iter().count(), phase.shared(), writes) {
        (0, _, _) => fail("walks no trees"),
        (_, true, true) => fail("writes trees that its other walks read"),
        (2.., false, _) => fail("writes trees, so it walks one tree set"),
        _ if phase.builds() && phase.reads != TreeSets::default() => {
            fail("builds or parses trees, so it reads no other tree set")
        }
        _ => Ok(()),
    }
}

/// A rule of a pass, as written.
#[derive(Clone, Copy)]
enum Written<'p> {
    Rewrite(&'p Pair<Rewrite>, &'p Section),
    Group(&'p Pair<spec::Value>),
}

/// One case of a pass to compile: the rule, its language, and its file's shapes.
type Case<'p> = (Written<'p>, Option<u8>, &'p Shapes);

/// Which function stands for which.
type Shadows = HashMap<FnId, FnId>;

/// What compiling the rules reads: the modules, the definitions and data,
/// and the declared indexes and row shapes the rules add to.
struct Compiler<'a> {
    registry: &'a Registry,
    program: &'a Program,
    modules: Vec<String>,
    data: &'a HashMap<String, u16>,
    /// Each language's data, the shared values overridden by its own.
    values: &'a [BTreeMap<String, DataSpec>],
    defs: HashMap<String, (u16, usize)>,
    /// The definitions only phases give, and their arity.
    phased: Vec<(String, usize)>,
    locals: Vec<HashMap<String, (u16, usize)>>,
    lang: &'a Lang,
    indexes: &'a RefCell<Vec<IndexSpec>>,
    tables: &'a Tables,
}

impl<'a> Compiler<'a> {
    /// Numbers the definitions: the shared ones, then those only phases
    /// give, then each language's own.
    fn new(
        registry: &'a Registry,
        program: &'a Program,
        data: &'a HashMap<String, u16>,
        values: &'a [BTreeMap<String, DataSpec>],
        tables: &'a Tables,
        lang: &'a Lang,
        indexes: &'a RefCell<Vec<IndexSpec>>,
    ) -> R<Self> {
        let mut defs = HashMap::new();
        for (at, d) in program.shared.defs.iter().enumerate() {
            defs.insert(d.name.clone(), (at as u16, d.params.len()));
        }
        let mut next = program.shared.defs.len();
        let mut phased = Vec::new();
        for phase in &program.pipeline.phases {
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
                    error(format!(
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
        for set in &program.sets {
            let mut own = HashMap::new();
            for d in &set.defs {
                if !defs.contains_key(&d.name) {
                    own.insert(d.name.clone(), (next as u16, d.params.len()));
                }
                next += 1;
            }
            locals.push(own);
        }
        Ok(Self {
            registry,
            program,
            modules: registry.modules.iter().map(|m| m.name.to_owned()).collect(),
            data,
            values,
            defs,
            phased,
            locals,
            lang,
            indexes,
            tables,
        })
    }

    fn scope<'s>(
        &'s self,
        slots: &'s RefCell<Slots>,
        effects: bool,
        shared: Option<(u16, usize)>,
        owner: Option<u8>,
    ) -> Scope<'s> {
        Scope {
            slots,
            modules: &self.modules,
            registry: self.registry,
            lang: self.lang,
            data: self.data,
            defs: &self.defs,
            locals: &self.locals,
            owner,
            indexes: self.indexes,
            tables: self.tables,
            effects,
            shared,
        }
    }

    /// A call to one of the core module's functions.
    fn core(&self, name: &str, args: Vec<Expr>) -> Expr {
        let f = self
            .registry
            .lookup("core", name)
            .expect("the core module declares the rule writes");
        Expr::Call {
            f,
            direct: false,
            args: args.into(),
        }
    }

    /// The languages a rule of `owner` compiles for: a shared pattern that
    /// reads data compiles once per language, since each has its own.
    fn owners(&self, pattern: &spec::Pattern, owner: Option<u8>) -> Vec<Option<u8>> {
        let read = Cell::new(false);
        let probe = |_: &str| {
            read.set(true);
            Some(Vec::new())
        };
        if owner.is_none() {
            let _ = pattern::pattern(pattern, &mut Slots::new(), self.lang, &probe);
        }
        match read.get() {
            true => (0..self.values.len()).map(|at| Some(at as u8)).collect(),
            false => vec![owner],
        }
    }

    /// A pattern over `owner`'s data, its first slots `params`.
    fn matcher(
        &self,
        pattern: &spec::Pattern,
        src: &str,
        owner: Option<u8>,
        params: &[String],
    ) -> R<Match> {
        let values = match owner {
            Some(at) => &self.values[usize::from(at)],
            None => &self.program.shared.data,
        };
        let data = |name: &str| {
            let spec = values.get(name);
            if spec.is_none() && !self.data.contains_key(name) {
                return None;
            }
            Some(spec.map(DataSpec::texts).unwrap_or_default())
        };
        let mut slots = Slots::params(params);
        let pat = pattern::pattern(pattern, &mut slots, self.lang, &data)?;
        let (depth, filter) = pattern::anchor_kinds(&pat)
            .ok_or_else(|| error("must match a node kind or capture $ROOT"))?;
        let kinds = match filter.kinds.is_empty() || filter.negate {
            true => vec![0],
            false => filter.kinds.clone(),
        };
        Ok(Match {
            src: src.into(),
            pat,
            depth,
            kinds,
            slots,
            lang: owner,
            edge: None,
        })
    }

    /// The definitions a phase gives: each to the function it names.
    fn defines(&self, spec: &spec::Phase) -> R<HashMap<FnId, FnId>> {
        let registry = self.registry;
        let mut defines = HashMap::new();
        for (name, to) in &spec.define {
            let fail = |why: String| error(format!("phase {}: define {name}: {why}", spec.name));
            let (def, arity) = self.defs[name];
            let (target, takes) = match &to.module {
                Some(module) => {
                    let id = registry
                        .lookup(module, &to.name)
                        .ok_or_else(|| fail(format!("no function {module}.{}", to.name)))?;
                    if registry.function(id).kind == Kind::Effect {
                        return Err(fail(format!("{module}.{} has effects", to.name)));
                    }
                    (id, registry.function(id).sig.len())
                }
                None => {
                    let &(at, takes) = self
                        .defs
                        .get(&to.name)
                        .ok_or_else(|| fail(format!("no definition {}", to.name)))?;
                    (registry.def_id(at), takes)
                }
            };
            if takes != arity {
                return Err(fail(format!(
                    "{name} takes {arity} arguments, {} takes {takes}",
                    to.name
                )));
            }
            defines.insert(registry.def_id(def), target);
        }
        Ok(defines)
    }

    /// Per module, the shared definitions its `DEFS` name.
    fn hooks(&self) -> R<Vec<Vec<FnId>>> {
        self.registry
            .modules
            .iter()
            .map(|m| {
                m.defs
                    .iter()
                    .map(|name| match self.defs.get(*name) {
                        Some(&(at, _)) => Ok(self.registry.def_id(at)),
                        None => Err(error(format!(
                            "module {} calls the definition {name}, which no rule file defines",
                            m.name
                        ))),
                    })
                    .collect()
            })
            .collect()
    }

    /// The shared definitions, then each language's own, in the order `new`
    /// numbered them; and per language, which shared definition its own
    /// replaces.
    fn defs(&self) -> R<(Vec<Def>, Vec<Shadows>)> {
        let mut defs = Vec::new();
        let mut latest: HashMap<&str, (u16, usize)> = HashMap::new();
        for d in &self.program.shared.defs {
            let replaced = self.replaced(&latest, d)?;
            defs.push(self.def(d, None, replaced)?);
            latest.insert(&d.name, ((defs.len() - 1) as u16, d.params.len()));
        }
        for (name, arity) in &self.phased {
            defs.push(Def {
                name: name.as_str().into(),
                cases: Cases::new(Vec::new(), Vec::new()),
                slots: (*arity).max(1),
            });
            latest.insert(name, ((defs.len() - 1) as u16, *arity));
        }
        let mut overrides = Vec::new();
        for (at, set) in self.program.sets.iter().enumerate() {
            let mut own = HashMap::new();
            let mut chain = latest.clone();
            for d in &set.defs {
                let replaced = self.replaced(&chain, d)?;
                defs.push(self.def(d, Some(at as u8), replaced)?);
                let id = (defs.len() - 1) as u16;
                if let Some(&(base, _)) = self.defs.get(&d.name) {
                    own.insert(self.registry.def_id(base), self.registry.def_id(id));
                }
                chain.insert(&d.name, (id, d.params.len()));
            }
            overrides.push(own);
        }
        Ok((defs, overrides))
    }

    /// The definition `d` replaces, which keeps its arity.
    fn replaced(
        &self,
        chain: &HashMap<&str, (u16, usize)>,
        d: &spec::Def,
    ) -> R<Option<(u16, usize)>> {
        match chain.get(d.name.as_str()) {
            Some(&(_, arity)) if arity != d.params.len() => Err(error(format!(
                "{}: define {} takes {arity} parameters",
                d.origin, d.name
            ))),
            found => Ok(found.copied()),
        }
    }

    fn def(&self, d: &spec::Def, owner: Option<u8>, shared: Option<(u16, usize)>) -> R<Def> {
        let at = |e: LoadError| error(format!("{}: define {}: {}", d.origin, d.name, e.0));
        let name: Box<str> = match owner {
            Some(_) => format!("{} ({})", d.name, d.origin).into(),
            None => d.name.clone().into(),
        };
        let cases = match &d.body {
            DefBody::Expr(line) => vec![(None, line)],
            DefBody::Cases(cases) => cases
                .iter()
                .map(|(rule, line)| (Some(rule), line))
                .collect(),
        };
        let mut compiled = Vec::new();
        let mut slots = d.params.len().max(1);
        for (rule, value) in cases {
            let in_rule = |e: LoadError| match rule {
                Some(rule) => at(within(&rule.src)(e)),
                None => at(e),
            };
            if rule.is_some_and(|r| r.step.is_some()) {
                return Err(in_rule(error("only a group rule follows edges")));
            }
            let pattern = rule.and_then(|r| r.pattern.as_ref());
            let owners = match pattern {
                Some(pattern) => self.owners(pattern, owner),
                None => vec![owner],
            };
            for at in owners {
                let m = pattern
                    .map(|p| self.matcher(p, &rule.expect("a pattern").src, at, &d.params))
                    .transpose()
                    .map_err(in_rule)?;
                let own = m
                    .as_ref()
                    .map_or_else(|| Slots::params(&d.params), |m| m.slots.clone());
                let cell = RefCell::new(own);
                let scope = self.scope(&cell, false, shared, owner);
                let guard = rule
                    .and_then(|r| r.when.as_ref())
                    .map(|w| scope.expr(w))
                    .transpose()
                    .map_err(in_rule)?;
                let value = scope
                    .expr(&value.expr)
                    .map_err(|e| in_rule(within(&value.src)(e)))?;
                slots = slots.max(cell.borrow().len());
                compiled.push((0, (m, guard, value)));
            }
        }
        let stops = vec![false; compiled.len()];
        Ok(Def {
            name,
            cases: Cases::new(compiled, stops),
            slots,
        })
    }

    fn phase(
        &self,
        spec: &spec::Phase,
        defs: &Arc<[Def]>,
        overrides: &[HashMap<FnId, FnId>],
        hooks: &[Vec<FnId>],
    ) -> R<Phase> {
        let (post, until_stable) = walk_of(spec)?;
        let defines = self.defines(spec)?;
        let placed = |set: &'a spec::Set| set.phases.get(&spec.name).into_iter().flatten();
        let shared: Vec<&Placed> = placed(&self.program.shared).collect();
        let sets: Vec<Vec<&Placed>> = self
            .program
            .sets
            .iter()
            .map(|s| placed(s).collect())
            .collect();
        let all = || shared.iter().chain(sets.iter().flatten());
        let grouped = all().all(|p| matches!(p.section.rules, Rules::Group(_)));
        if !grouped && all().any(|p| matches!(p.section.rules, Rules::Group(_))) {
            return Err(error(format!(
                "phase {}: a phase's sections are all groups or all passes",
                spec.name
            )));
        }
        let (mut passes, mut by_lang, mut mounted_by_lang) = (Vec::new(), Vec::new(), Vec::new());
        if grouped {
            let mut cases = Vec::new();
            for (at, own) in sets.iter().enumerate() {
                let own = own.iter().filter(|p| !p.shared);
                cases.extend(own.map(|p| (&p.section, Some(at as u8), &*p.shapes)));
            }
            cases.extend(shared.iter().map(|p| (&p.section, None, &*p.shapes)));
            passes.push(self.pass(&cases, post)?);
            by_lang = vec![vec![0]; sets.len()];
            mounted_by_lang = vec![Vec::new(); sets.len()];
        } else {
            for (at, stages) in sets.iter().enumerate() {
                let (mut mine, mut inside) = (Vec::new(), Vec::new());
                for p in stages {
                    match p.section.mounted {
                        true => inside.push(passes.len() as u16),
                        false => mine.push(passes.len() as u16),
                    }
                    passes.push(self.pass(&[(&p.section, Some(at as u8), &p.shapes)], post)?);
                }
                by_lang.push(mine);
                mounted_by_lang.push(inside);
            }
        }
        let shadows = shadows(&defines, overrides);
        let (deps, modules, reached) = reach(self.registry, defs, &shadows, hooks, &passes);
        for (name, _) in &self.phased {
            let id = self.registry.def_id(self.defs[name].0);
            if reached[usize::from(id.0)] && !defines.contains_key(&id) {
                return Err(error(format!(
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
        let phase = Phase {
            name: spec.name.clone(),
            label: Box::leak(label.into_boxed_str()),
            budget: spec.budget.clone(),
            walks: tree_sets(self.lang, spec, &spec.walks)?,
            reads: tree_sets(self.lang, spec, &spec.reads)?,
            input: self.lang.input_set(),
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
            mounted_by_lang,
        };
        check_walks(&phase)?;
        Ok(phase)
    }

    /// One pass over `sections`, each with the language whose rules it holds
    /// and its file's shapes. A stage's rewrites are each their own group,
    /// and a replacing one stops its node; a group section's rules join the
    /// group of its name, a language's before the shared ones.
    fn pass(&self, sections: &[(&'a Section, Option<u8>, &'a Shapes)], post: bool) -> R<Pass> {
        let mut groups: Vec<(Option<&str>, Vec<Case>)> = Vec::new();
        for &(section, owner, shapes) in sections {
            match &section.rules {
                Rules::Rewrites(pairs) => {
                    cancelled_tags(section, pairs)?;
                    groups.extend(pairs.iter().map(|pair| {
                        (None, vec![(Written::Rewrite(pair, section), owner, shapes)])
                    }));
                }
                Rules::Group(pairs) => {
                    let name = Some(section.name.as_str());
                    let at = match groups.iter().position(|(g, _)| *g == name) {
                        Some(at) => at,
                        None => {
                            groups.push((name, Vec::new()));
                            groups.len() - 1
                        }
                    };
                    let cases = pairs.iter().map(|p| (Written::Group(p), owner, shapes));
                    groups[at].1.extend(cases);
                }
            }
        }
        let mut pass = Pass {
            cases: Cases::new(Vec::new(), Vec::new()),
            slots: 1,
            templates: Vec::new(),
            post,
            repeat: sections.iter().any(|(s, ..)| s.repeat),
            tag_keys: Vec::new(),
            parses: false,
        };
        let (mut cases, mut stops) = (Vec::new(), Vec::new());
        for (group, (_, written)) in groups.into_iter().enumerate() {
            for (rule, owner, shapes) in written {
                let (spec, origin) = match rule {
                    Written::Rewrite(p, _) => (&p.rule, &p.origin),
                    Written::Group(p) => (&p.rule, &p.origin),
                };
                let in_rule = |e: LoadError| error(format!("{origin}: {}", within(&spec.src)(e).0));
                let pattern = spec
                    .pattern
                    .as_ref()
                    .ok_or_else(|| in_rule(error("`_` matches only in a definition")))?;
                if spec.step.is_some() && matches!(rule, Written::Rewrite(..)) {
                    return Err(in_rule(error("only a group rule follows edges")));
                }
                for owner in self.owners(pattern, owner) {
                    let (m, guard, value, stop) =
                        self.case(rule, pattern, owner, shapes, cases.len(), &mut pass)?;
                    stops.push(stop);
                    cases.push((group as u16, (Some(m), guard, value)));
                }
            }
        }
        pass.cases = Cases::new(cases, stops);
        Ok(pass)
    }

    /// One case of `pass`: its match, guard and value, and whether it stops
    /// its node.
    fn case(
        &self,
        rule: Written,
        pattern: &spec::Pattern,
        owner: Option<u8>,
        shapes: &Shapes,
        case: usize,
        pass: &mut Pass,
    ) -> R<(Match, Option<Expr>, Expr, bool)> {
        let (spec, origin, text) = match rule {
            Written::Rewrite(p, _) => (&p.rule, &p.origin, &p.text),
            Written::Group(p) => (&p.rule, &p.origin, &p.text),
        };
        let in_rule = |e: LoadError| error(format!("{origin}: {}", within(&spec.src)(e).0));
        let mut m = self
            .matcher(pattern, &spec.src, owner, &[])
            .map_err(in_rule)?;
        let guard = spec
            .when
            .as_ref()
            .map(|w| {
                self.scope(&RefCell::new(m.slots.clone()), true, None, owner)
                    .expr(w)
            })
            .transpose()
            .map_err(in_rule)?;
        let cell = RefCell::new(m.slots.clone());
        let (value, stop) = match rule {
            Written::Rewrite(pair, section) => {
                let in_value = |e: LoadError| in_rule(within(text)(e));
                let built = pass.templates.len();
                let value = self
                    .rewrite(&pair.value, &m, case as u16, &cell, shapes, pass)
                    .map_err(in_value)?;
                let made = &pass.templates[built..];
                if section.repeat && made.iter().any(|t| !t.replace) {
                    return Err(in_value(error("a repeat stage cannot append")));
                }
                (value, made.iter().any(|t| t.replace))
            }
            Written::Group(pair) => {
                let step = spec
                    .step
                    .as_ref()
                    .map(|step| {
                        let edge = self.edge_step(&step.kind, step.lacking.as_deref())?;
                        Ok::<_, LoadError>((edge, cell.borrow_mut().slot(&step.target)))
                    })
                    .transpose()
                    .map_err(in_rule)?;
                let value = self.values_of(&pair.value, &cell, owner).map_err(in_rule)?;
                let value = match step {
                    Some(((kind, lacking), target)) => {
                        m.edge = Some((kind, lacking));
                        let edges = Box::new(Expr::Edges(kind, lacking));
                        Expr::Every(edges, target, Box::new(value))
                    }
                    None => value,
                };
                (value, false)
            }
        };
        let parse = self.registry.lookup("core", "parse");
        value.calls(&mut |f| pass.parses |= Some(f) == parse);
        pass.slots = pass.slots.max(cell.borrow().len());
        Ok((m, guard, value, stop))
    }

    /// A rewrite's value: an expression, or a `build` per template and a
    /// `tag` per note not set on a replacing build.
    fn rewrite(
        &self,
        value: &Rewrite,
        m: &Match,
        case: u16,
        slots: &RefCell<Slots>,
        shapes: &Shapes,
        pass: &mut Pass,
    ) -> R<Expr> {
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
            .map(|t| pattern::template(t, &m.slots, self.lang, shapes, &mut text))
            .collect::<R<_>>()?;
        let mut tag_on = None;
        let mut tags = Vec::new();
        for note in notes {
            if let Some(kind) = &note.on {
                let kind = self.lang.intern_kind(kind);
                if tag_on.replace(kind).is_some_and(|k| k != kind) {
                    return Err(error("tags go on one kind"));
                }
            }
            let val = match &note.value {
                spec::NoteValue::Expr(e) => scope.expr(e)?,
                spec::NoteValue::Text(t) => Expr::Lit(Val::Sym(self.lang.syms.intern(t))),
            };
            let key = self.lang.syms.intern(&note.key);
            pass.tag_keys.push(key);
            tags.push((key, val));
        }
        let mut unique = unique
            .as_ref()
            .map(|p| {
                let mut slots = Slots::new();
                let pat = pattern::pattern(p, &mut slots, self.lang, &|_| None)?;
                let (depth, kind) =
                    pattern::anchor(&pat).ok_or_else(|| error("unique anchors at no kind"))?;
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
            let mut args = vec![number(pass.templates.len() as u32), Expr::Var(0)];
            args.extend(tags.iter().map(|(_, val)| val.clone()));
            args.extend(tpl.texts().into_iter().cloned());
            writes.push(self.core("build", args));
            pass.templates.push(Template {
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

    fn edge_step(&self, kind: &str, lacking: Option<&str>) -> R<(EdgeKind, Option<u8>)> {
        let edge = self
            .lang
            .edge_kind(kind)
            .ok_or_else(|| error(format!("edge kind {kind} is not in pipeline.yaml edges")))?;
        let lacking = lacking
            .map(|name| {
                self.lang
                    .edge_attribute(name)
                    .filter(|&slot| !self.lang.edge_attributes()[slot].node)
                    .map(|slot| slot as u8)
                    .ok_or_else(|| error(format!("{name} is not a symbol edge attribute")))
            })
            .transpose()?;
        Ok((edge, lacking))
    }

    /// A group rule's value: the union of its expressions or edges.
    fn values_of(&self, value: &spec::Value, slots: &RefCell<Slots>, owner: Option<u8>) -> R<Expr> {
        let scope = self.scope(slots, true, None, owner);
        let parts = match value {
            spec::Value::Edges(edges) => edges
                .iter()
                .map(|e| self.edge(e, &scope))
                .collect::<R<_>>()?,
            spec::Value::Exprs(lines) => lines
                .iter()
                .map(|line| expr(&scope, line))
                .collect::<R<_>>()?,
        };
        Ok(union(parts))
    }

    /// An edge's write: from the innermost scope above the node unless it
    /// names `from`.
    fn edge(&self, edge: &spec::Edge, scope: &Scope) -> R<Expr> {
        let (kind, _) = self.edge_step(&edge.kind, None)?;
        let declared = self.lang.edge_attributes();
        let mut attrs: Vec<Option<&Line>> = vec![None; declared.len()];
        for (name, value) in &edge.attributes {
            let slot = self
                .lang
                .edge_attribute(name)
                .ok_or_else(|| error(format!("unknown edge field {name}")))?;
            attrs[slot] = Some(value);
        }
        let to = expr(scope, &edge.to)?;
        let from = match &edge.from {
            Some(from) => expr(scope, from)?,
            None => self.core("scope", vec![Expr::Var(0)]),
        };
        fn literal(line: &Line) -> Option<&str> {
            match &line.expr {
                spec::Expr::Name(name, _)
                    if name.chars().all(|c| c.is_ascii_lowercase() || c == '_') =>
                {
                    Some(name.as_str())
                }
                _ => None,
            }
        }
        let per_target = declared.iter().zip(&attrs).any(|(attribute, value)| {
            !attribute.node && value.is_some_and(|v| literal(v).is_none())
        });
        let target = per_target.then(|| scope.slots.borrow_mut().slot("TARGET"));
        let mut values = Vec::with_capacity(declared.len());
        for (attribute, value) in declared.iter().zip(attrs) {
            values.push(match value {
                None => Expr::Empty,
                Some(value) => match literal(value) {
                    Some(name) if !attribute.node => {
                        Expr::Lit(Val::Sym(self.lang.syms.intern(name)))
                    }
                    _ => expr(scope, value)?,
                },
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

    /// Every declared index, compiled for every language its pattern reads
    /// data of. Compiling a key can declare no further index.
    fn indexers(&self) -> R<Vec<Indexer>> {
        let indexes = self.indexes.borrow().clone();
        let mut out = Vec::new();
        for (id, index) in indexes.iter().enumerate() {
            let (pattern, key) = &index.label;
            let fail = |e: LoadError| error(format!("index {pattern}: {}", e.0));
            for owner in self.owners(&index.pattern, None) {
                let at = self
                    .matcher(&index.pattern, pattern, owner, &[])
                    .map_err(fail)?;
                let key_expr = match (&index.key, key) {
                    (Some(e), Some(src)) => self
                        .scope(&RefCell::new(at.slots.clone()), false, None, index.lang)
                        .expr(e)
                        .map_err(|e| fail(within(src)(e)))?,
                    _ if at.slots.len() > 1 => Expr::Var(1),
                    _ => Expr::Var(0),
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
}

/// An expression of a line, its errors after the line.
fn expr(scope: &Scope, line: &Line) -> R<Expr> {
    scope.expr(&line.expr).map_err(within(&line.src))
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

/// Each row shape's id and value names, by shape name.
type Tables = HashMap<String, (u16, Vec<String>)>;

/// The row shapes, in name order, and their ids and value names by name.
fn row_shapes(specs: &BTreeMap<String, Vec<String>>) -> (Vec<RowShape>, Tables) {
    let rows: Vec<RowShape> = specs
        .iter()
        .map(|(name, values)| RowShape {
            name: name.clone(),
            values: values.clone(),
        })
        .collect();
    let tables = rows
        .iter()
        .enumerate()
        .map(|(at, r)| (r.name.clone(), (at as u16, r.values.clone())))
        .collect();
    (rows, tables)
}

/// Fails when a stage sets a tag that a later rule always overwrites: the
/// later rule matches every node of its kind, so an earlier rule anchored at
/// that kind that writes a different value to the same tag never stays,
/// since the last write wins. The general rule belongs first.
fn cancelled_tags(stage: &Section, pairs: &[Pair<Rewrite>]) -> R<()> {
    let notes = |pair: &Pair<Rewrite>| match &pair.value {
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
                    return Err(error(format!(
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

    fn stage(pairs: &[(&str, &str)]) -> R<()> {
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
            module: "test".into(),
            mounted: false,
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

    /// The shipped modules and one test language module per entry, `one`,
    /// `two`, ..., each read by a frontend of its own.
    fn load_langs(langs: &[&str]) -> R<Pipeline> {
        load_with(crate::config::PIPELINE, langs)
    }

    fn load_with(pipeline: &str, langs: &[&str]) -> R<Pipeline> {
        const NAMES: [&str; 2] = ["one", "two"];
        let mut modules = crate::config::MODULES.to_vec();
        let owned: Vec<(String, String)> = langs
            .iter()
            .zip(NAMES)
            .map(|(yaml, name)| {
                let head =
                    format!("module:\n  name: {name}\n  layer: languages\n  applies: {{ language: {name} }}\n");
                (format!("{name}.yaml"), head + yaml)
            })
            .collect();
        modules.extend(owned.iter().map(|(p, y)| (p.as_str(), y.as_str())));
        let frontends: Vec<_> = NAMES[..langs.len()]
            .iter()
            .map(|n| (Some(*n), true))
            .collect();
        let (program, _) = super::super::read::program(&super::super::read::Sources {
            pipeline,
            modules: &modules,
            frontends: &frontends,
        })?;
        Pipeline::build(&Lang::default(), &program, crate::modules::ALL)
    }

    fn load_error(langs: &[&str]) -> String {
        load_langs(langs).err().expect("the rules fail to load").0
    }

    const CALLS_LOCAL: &str = "
define:
  shout(ROOT): '$ROOT | file'
  keyed(ROOT): \"select(project, '(__dir)' by shout($ROOT), $ROOT)\"
stages:
  canonicalize:
    - stage: normalize
      rewrite:
        - '(source_file)': '(__name @$ROOT | shout)'
";

    #[test]
    fn a_language_local_definition_is_callable_from_its_rules_and_select_keys() {
        load_langs(&[CALLS_LOCAL]).expect("the local loads");
    }

    #[test]
    fn another_languages_rules_cannot_call_a_local_definition() {
        let other = "
stages:
  canonicalize:
    - stage: normalize
      rewrite:
        - '(source_file)': '(__name @$ROOT | shout)'
";
        let error = load_error(&[CALLS_LOCAL, other]);
        assert!(error.contains("no definition or function"), "{error}");
    }

    #[test]
    fn two_languages_of_one_engine_defining_one_name_fail_to_load() {
        let first = "define:\n  shout(ROOT): '$ROOT'\n";
        let second = "define:\n  shout(ROOT): '$ROOT | read'\n";
        let error = load_error(&[first, second]);
        assert!(
            error.contains("define shout: one defines it already"),
            "{error}"
        );
    }

    #[test]
    fn languages_of_one_engine_join_list_data_only_when_it_says_extend() {
        let roots = |extend: bool| {
            let value = match extend {
                true => "{ extend: true, items: [src] }",
                false => "[src]",
            };
            format!("data:\n  source_roots: {value}\n")
        };
        let error = load_error(&[&roots(false), &roots(false)]);
        assert!(
            error.contains("data source_roots: one and two set it in one layer"),
            "{error}"
        );
        load_langs(&[&roots(true), &roots(true)]).expect("extended lists join");
    }

    #[test]
    fn a_local_named_like_a_shared_definition_keeps_the_shared_arity() {
        let redefinition = "define:\n  override parent(ROOT, EXTRA): '$ROOT'\n";
        let error = load_error(&[redefinition]);
        assert!(error.contains("parent takes 1 parameters"), "{error}");
    }

    #[test]
    fn a_parse_after_the_trees_freeze_fails_to_load() {
        let late = "
stages:
  display:
    - stage: embed
      rewrite:
        - '(source_file)': 'parse($ROOT, @$ROOT)'
";
        let pipeline = crate::config::PIPELINE.replace(
            "  - { name: project,",
            "  - { name: late, walks: [files] }\n  - { name: project,",
        );
        let late = late.replace("display", "late");
        let error = load_with(&pipeline, &[&late])
            .err()
            .expect("the parse fails to load")
            .0;
        assert_eq!(
            error,
            "phase late builds or parses trees after phase link froze them"
        );
        let error = load_error(&[&late.replace("late", "display")]);
        assert_eq!(
            error,
            "phase display: builds or parses trees, so it reads no other tree set"
        );
    }

    #[test]
    fn replacing_a_stage_or_definition_needs_override() {
        let stage = "stages:\n  display:\n    - stage: language\n";
        let error = load_error(&[stage]);
        assert!(
            error.ends_with(
                "stage language: display has it already; say `override: true` to replace it"
            ),
            "{error}"
        );
        load_langs(&["stages:\n  display:\n    - stage: language\n      override: true\n"])
            .expect("an override loads");
        let define = load_error(&["define:\n  parent(ROOT): '$ROOT'\n"]);
        assert!(
            define.contains("define parent: define defines it already; say `override parent`"),
            "{define}"
        );
        let nothing = load_error(&["define:\n  override nothing(ROOT): '$ROOT'\n"]);
        assert!(
            nothing.ends_with("define nothing: overrides no definition"),
            "{nothing}"
        );
    }

    #[test]
    fn a_stage_placed_by_a_missing_stage_or_an_import_cycle_fails_to_load() {
        let placed = load_error(&["stages:\n  display:\n    - stage: mine\n      before: nope\n"]);
        assert!(
            placed.ends_with("stage mine: names nope, which no earlier stage is"),
            "{placed}"
        );
        let cycle = load_error(&["  imports: [two]\n", "  imports: [one]\n"]);
        assert!(
            cycle.contains("imports cycle: one -> two -> one"),
            "{cycle}"
        );
    }

    fn rewrite_error(rule: &str, value: &str) -> String {
        let yaml = format!(
            "stages:\n  canonicalize:\n    - stage: s\n      rewrite:\n        - '{rule}': '{value}'\n"
        );
        load_error(&[&yaml])
    }

    #[test]
    fn name_errors_give_the_column_in_the_string_before_them() {
        let guard = rewrite_error("(source_file) when $Y", "(__name @$ROOT)");
        assert!(
            guard.ends_with("\"(source_file) when $Y\": at 19: unknown capture $Y"),
            "{guard}"
        );
        let call = rewrite_error("(source_file) when nope($ROOT)", "(__name @$ROOT)");
        assert!(
            call.ends_with(": at 19: no definition or function nope"),
            "{call}"
        );
        let template = rewrite_error("(source_file)", "(__name @$Z)");
        assert!(
            template.ends_with("\"(__name @$Z)\": at 8: unknown capture $Z"),
            "{template}"
        );
        let define = load_error(&["define:\n  f(ROOT): '$ROOT | nope'\n"]);
        assert!(
            define.ends_with("define f: \"$ROOT | nope\": at 8: no definition or function nope"),
            "{define}"
        );
    }
}
