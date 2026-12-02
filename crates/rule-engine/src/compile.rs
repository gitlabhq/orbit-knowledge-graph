//! Builds phases from a `spec::Program`. Every rule is a case whose value is
//! an expression; what a rule writes (edges, rows, tags, trees) is an op in
//! that expression.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::expr::{Expr, IndexSpec, Scope};
use super::pattern::{self, Shapes, Slots, Tpl};
use super::program::{
    Cases, Def, Group, Indexer, Match, Pass, Phase, Pipeline, Roles, RowShape, Template, TreeSets,
};
use super::spec::{self, DataSpec, DefBody, Line, Pair, Placed, Program, Rewrite, Rules, Section};
use super::{Entry, Id, Kind, Val, Vals};
use crate::Error;
use crate::host::{Registration, Registry};
use crate::intern::{Symbols, TreeSet};
use crate::tree::{EDGE_ATTRIBUTES, EdgeAttribute, EdgeKind};

type R<T> = Result<T, Error>;

fn error(what: impl Into<String>) -> Error {
    Error(what.into())
}

/// The error of a string's value, after the string: offsets in it index the string.
fn within(src: &str) -> impl Fn(Error) -> Error + '_ {
    move |e| error(format!("{src:?}: {}", e.0))
}

impl Pipeline {
    /// Compiles `program` against the mounted `modules`; a tree's rules are
    /// its rule set's entry in `program.sets`.
    pub(crate) fn build(
        symbols: &Symbols,
        program: &Program,
        modules: Vec<Registration>,
    ) -> R<Self> {
        let registry = Registry::new(modules);
        let spec = &program.pipeline;
        for edge in &spec.edges {
            symbols.edges.intern(edge);
        }
        let declared = Error("these symbols already serve another engine".into());
        symbols
            .edge_attributes
            .set(edge_attributes(spec)?)
            .map_err(|_| declared.clone())?;
        symbols
            .tree_sets
            .set(declared_tree_sets(spec)?)
            .map_err(|_| declared)?;
        for kind in &spec.kinds {
            symbols.vocabulary.intern(kind);
            symbols.intern_kind(kind);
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
        let values = data_values(&settings, &names, symbols);
        let enclosing: Vec<u16> = spec.scopes.iter().map(|k| symbols.intern_kind(k)).collect();
        let roles = registry
            .modules
            .iter()
            .map(|m| bind_roles(spec, symbols, m.name, m.kinds, m.tags))
            .collect::<R<Vec<_>>>()?;
        let mount = registry
            .modules
            .iter()
            .zip(&roles)
            .find(|(m, _)| m.name == "core")
            .map_or(0, |(_, r)| r.kinds[0]);
        let (rows, tables) = row_shapes(&program.shared.rows);
        let indexes = RefCell::new(Vec::new());
        let compiler = Compiler::new(
            &registry, program, &ids, &settings, &tables, symbols, &indexes,
        )?;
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
            phase.indexers = indexers.clone();
        }
        let groups = spec
            .groups
            .iter()
            .map(|g| group(g, &phases))
            .collect::<R<Vec<_>>>()?;
        Ok(Self {
            registry,
            phases,
            groups,
            index_count,
            rows,
            settings,
            hooks,
            mount,
        })
    }

    /// Checks the invariants no compiled pipeline may break.
    pub(crate) fn validate(&self, symbols: &Symbols) -> R<()> {
        self.phases.iter().try_for_each(check_walks)?;
        let (own, rest) = self.split();
        let grouped = |phase: &Phase| {
            let at = self.phases.iter().position(|p| std::ptr::eq(p, phase));
            self.groups
                .iter()
                .any(|g| at.is_some_and(|at| g.phases.contains(&at)))
        };
        for (at, group) in self.groups.iter().enumerate() {
            if let Some(other) = self.groups[..at]
                .iter()
                .find(|o| o.phases.start < group.phases.end && group.phases.start < o.phases.end)
            {
                return Err(error(format!(
                    "groups {} and {} share a phase",
                    other.name, group.name
                )));
            }
        }
        for (phases, set) in [own, rest].into_iter().flat_map(|phases| {
            (0..symbols.tree_sets().len()).map(move |set| (phases, Id::new(set as u32)))
        }) {
            let walks = |p: &Phase| p.walks.has(set);
            let Some(at) = phases.iter().position(|p| walks(p) && !p.builds()) else {
                continue;
            };
            if let Some(late) = phases[at..]
                .iter()
                .find(|p| walks(p) && p.builds() && !grouped(p))
            {
                return Err(error(format!(
                    "phase {} builds or parses trees after phase {} froze them",
                    late.name, phases[at].name
                )));
            }
        }
        let input = symbols.input_set();
        if let Some(late) = rest
            .iter()
            .find(|p| p.walks.has(input) && p.builds() && !grouped(p))
        {
            return Err(error(format!(
                "phase {} builds trees after a phase that reads more than one tree",
                late.name
            )));
        }
        Ok(())
    }
}

fn group(spec: &spec::Group, phases: &[Phase]) -> R<Group> {
    if spec.until != "stable" {
        return Err(error(format!(
            "group {}: unknown until: {}",
            spec.name, spec.until
        )));
    }
    let at = |name: &String| {
        phases
            .iter()
            .position(|p| &p.name == name)
            .ok_or_else(|| error(format!("group {}: unknown phase: {name}", spec.name)))
    };
    let (Some(first), Some(last)) = (spec.phases.first(), spec.phases.last()) else {
        return Err(error(format!("group {} loops no phases", spec.name)));
    };
    let (start, end) = (at(first)?, at(last)? + 1);
    let named: Vec<&str> = phases[start..end.max(start)]
        .iter()
        .map(|p| p.name.as_str())
        .collect();
    if named != spec.phases.iter().map(String::as_str).collect::<Vec<_>>() {
        return Err(error(format!(
            "group {}: its phases run next to each other in pipeline order",
            spec.name
        )));
    }
    Ok(Group {
        name: spec.name.clone(),
        phases: start..end,
        max_passes: spec
            .max_passes
            .unwrap_or(crate::MAX_FIXPOINT_ROUNDS as usize),
    })
}

/// The ids pipeline.yaml binds to one user's kind and tag roles.
fn bind_roles(
    spec: &spec::Pipeline,
    symbols: &Symbols,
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
                true => Ok(symbols.intern_kind(&kind)),
                false => Err(error(format!(
                    "{user}: kind {kind} is not in pipeline.yaml kinds"
                ))),
            }
        })
        .collect::<R<_>>()?;
    let tags = tags
        .iter()
        .map(|role| Ok(symbols.syms.intern(&pick(&bound.tags, role, "tag")?)))
        .collect::<R<_>>()?;
    Ok(Roles { kinds, tags })
}

/// Each scope's data values, in `names` order; empty where neither the
/// scope nor the shared rules give one.
fn data_values(
    merged: &[BTreeMap<String, DataSpec>],
    names: &BTreeSet<&String>,
    symbols: &Symbols,
) -> Vec<Vec<Vals>> {
    fn vals(spec: &DataSpec, symbols: &Symbols, out: &mut Vals) {
        match spec {
            DataSpec::Bool(b) => out.push(Val::Bool(*b)),
            DataSpec::Num(n) => out.push(Val::Sym(*n)),
            DataSpec::Str(s) => out.push(match symbols.vocabulary.lookup(s) {
                0 => Val::Sym(symbols.syms.intern(s)),
                _ => Val::Kind(symbols.intern_kind(s)),
            }),
            DataSpec::List(items) => items.iter().for_each(|i| vals(i, symbols, out)),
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
                        vals(spec, symbols, &mut out);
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

/// The tree sets pipeline.yaml declares; exactly one is per input.
fn declared_tree_sets(spec: &spec::Pipeline) -> R<Vec<TreeSet>> {
    let sets = spec
        .tree_sets
        .iter()
        .map(|(name, kind)| match kind.as_str() {
            "per_input" | "whole" => Ok(TreeSet {
                name: name.clone(),
                per_input: kind == "per_input",
            }),
            other => Err(error(format!("tree set {name}: unknown kind {other}"))),
        })
        .collect::<R<Vec<_>>>()?;
    match sets.iter().filter(|s| s.per_input).count() {
        1 => Ok(sets),
        _ => Err(error("pipeline.yaml declares one per_input tree set")),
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

fn tree_sets(symbols: &Symbols, spec: &spec::Phase, names: &[String]) -> R<TreeSets> {
    let mut sets = TreeSets::default();
    for name in names {
        let set = symbols
            .tree_set(name)
            .ok_or_else(|| error(format!("phase {}: unknown tree set: {name}", spec.name)))?;
        sets.0 |= TreeSets::only(set).0;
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

/// One case of a pass to compile: the rule, its scope, and its file's shapes.
type Case<'p> = (Written<'p>, Option<u8>, &'p Shapes);

/// Which function stands for which.
type Shadows = HashMap<Id<Entry>, Id<Entry>>;

/// What compiling the rules reads: the modules, the definitions and data,
/// and the declared indexes and row shapes the rules add to.
struct Compiler<'a> {
    registry: &'a Registry,
    program: &'a Program,
    modules: Vec<String>,
    data: &'a HashMap<String, u16>,
    /// Each scope's data, the shared values overridden by its own.
    values: &'a [BTreeMap<String, DataSpec>],
    defs: HashMap<String, (u16, usize)>,
    /// The definitions only phases give, and their arity.
    phased: Vec<(String, usize)>,
    locals: Vec<HashMap<String, (u16, usize)>>,
    symbols: &'a Symbols,
    indexes: &'a RefCell<Vec<IndexSpec>>,
    tables: &'a Tables,
}

impl<'a> Compiler<'a> {
    /// Numbers the definitions: the shared ones, then those only phases
    /// give, then each scope's own.
    fn new(
        registry: &'a Registry,
        program: &'a Program,
        data: &'a HashMap<String, u16>,
        values: &'a [BTreeMap<String, DataSpec>],
        tables: &'a Tables,
        symbols: &'a Symbols,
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
            symbols,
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
            symbols: self.symbols,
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

    /// The scopes a rule of `owner` compiles for: a shared pattern that
    /// reads data compiles once per scope, since each has its own.
    fn owners(&self, pattern: &spec::Pattern, owner: Option<u8>) -> Vec<Option<u8>> {
        let read = Cell::new(false);
        let probe = |_: &str| {
            read.set(true);
            Some(Vec::new())
        };
        if owner.is_none() {
            let _ = pattern::pattern(pattern, &mut Slots::new(), self.symbols, &probe);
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
        let pat = pattern::pattern(pattern, &mut slots, self.symbols, &data)?;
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
            owner,
            edge: None,
        })
    }

    /// The definitions a phase gives: each to the function it names.
    fn defines(&self, spec: &spec::Phase) -> R<HashMap<Id<Entry>, Id<Entry>>> {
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
    fn hooks(&self) -> R<Vec<Vec<Id<Entry>>>> {
        self.registry
            .modules
            .iter()
            .map(|m| {
                m.defs
                    .iter()
                    .map(|name| match self.defs.get(*name) {
                        Some(&(at, _)) => Ok(self.registry.def_id(at)),
                        None => Err(error(format!(
                            "module {} calls the definition {name}, which no rule module defines",
                            m.name
                        ))),
                    })
                    .collect()
            })
            .collect()
    }

    /// The shared definitions, then each scope's own, in the order `new`
    /// numbered them; and per scope, which shared definition its own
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
                cache: super::spec::Cache::Off,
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
        let at = |e: Error| error(format!("{}: define {}: {}", d.origin, d.name, e.0));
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
            let in_rule = |e: Error| match rule {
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
            cache: d.cache,
        })
    }

    fn phase(
        &self,
        spec: &spec::Phase,
        defs: &Arc<[Def]>,
        overrides: &[HashMap<Id<Entry>, Id<Entry>>],
        hooks: &[Vec<Id<Entry>>],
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
            if reached[id.index()] && !defines.contains_key(&id) {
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
            walks: tree_sets(self.symbols, spec, &spec.walks)?,
            reads: tree_sets(self.symbols, spec, &spec.reads)?,
            input: self.symbols.input_set(),
            until_stable,
            declared_builds: spec.builds,
            modules,
            data: Vec::new(),
            defs: defs.clone(),
            deps,
            shadows,
            enclosing: Vec::new(),
            roles: Vec::new(),
            indexers: Vec::new().into(),
            passes,
            by_lang,
            mounted_by_lang,
        };
        Ok(phase)
    }

    /// One pass over `sections`, each with the scope whose rules it holds
    /// and its file's shapes. A stage's rewrites are each their own group,
    /// and a replacing one stops its node; a group section's rules join the
    /// group of its name, a scope's before the shared ones.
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
                let in_rule = |e: Error| error(format!("{origin}: {}", within(&spec.src)(e).0));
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
        let in_rule = |e: Error| error(format!("{origin}: {}", within(&spec.src)(e).0));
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
                let in_value = |e: Error| in_rule(within(text)(e));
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
                        Ok::<_, Error>((edge, cell.borrow_mut().slot(&step.target)))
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
            Rewrite::Expr(e) => return self.scope(slots, true, None, m.owner).expr(e),
            Rewrite::Build {
                append,
                templates,
                unique,
                notes,
            } => (*append, templates, unique, notes),
        };
        let replace = !append && !tpls.is_empty();
        let scope = self.scope(slots, false, None, m.owner);
        let mut text = |e: &spec::Expr| scope.expr(e);
        let tpls: Vec<Tpl<Expr>> = tpls
            .iter()
            .map(|t| pattern::template(t, &m.slots, self.symbols, shapes, &mut text))
            .collect::<R<_>>()?;
        let mut tag_on = None;
        let mut tags = Vec::new();
        for note in notes {
            if let Some(kind) = &note.on {
                let kind = self.symbols.intern_kind(kind);
                if tag_on.replace(kind).is_some_and(|k| k != kind) {
                    return Err(error("tags go on one kind"));
                }
            }
            let val = match &note.value {
                spec::NoteValue::Expr(e) => scope.expr(e)?,
                spec::NoteValue::Text(t) => Expr::Lit(Val::Sym(self.symbols.syms.intern(t))),
            };
            let key = self.symbols.syms.intern(&note.key);
            pass.tag_keys.push(key);
            tags.push((key, val));
        }
        let mut unique = unique
            .as_ref()
            .map(|p| {
                let mut slots = Slots::new();
                let pat = pattern::pattern(p, &mut slots, self.symbols, &|_| None)?;
                let (depth, kind) =
                    pattern::anchor(&pat).ok_or_else(|| error("unique anchors at no kind"))?;
                Ok::<_, Error>((pat, depth, kind, slots.len()))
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
            .symbols
            .edge_kind(kind)
            .ok_or_else(|| error(format!("edge kind {kind} is not in pipeline.yaml edges")))?;
        let lacking = lacking
            .map(|name| {
                self.symbols
                    .edge_attribute(name)
                    .filter(|&slot| !self.symbols.edge_attributes()[slot].node)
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
        let declared = self.symbols.edge_attributes();
        let mut attrs: Vec<Option<&Line>> = vec![None; declared.len()];
        for (name, value) in &edge.attributes {
            let slot = self
                .symbols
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
                        Expr::Lit(Val::Sym(self.symbols.syms.intern(name)))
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

    /// Every declared index, compiled for every scope its pattern reads
    /// data of. Compiling a key can declare no further index.
    fn indexers(&self) -> R<Vec<Indexer>> {
        let indexes = self.indexes.borrow().clone();
        let mut out = Vec::new();
        for (id, index) in indexes.iter().enumerate() {
            let (pattern, key) = &index.label;
            let fail = |e: Error| error(format!("index {pattern}: {}", e.0));
            for owner in self.owners(&index.pattern, None) {
                let at = self
                    .matcher(&index.pattern, pattern, owner, &[])
                    .map_err(fail)?;
                let key_expr = match (&index.key, key) {
                    (Some(e), Some(src)) => self
                        .scope(&RefCell::new(at.slots.clone()), false, None, index.owner)
                        .expr(e)
                        .map_err(|e| fail(within(src)(e)))?,
                    _ if at.slots.len() > 1 => Expr::Var(1),
                    _ => Expr::Var(0),
                };
                out.push(Indexer {
                    at,
                    id: Id::new(id as u32),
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

/// Per scope, then for trees of no scope: each redefined definition's
/// redefinition, and each definition the phase defines, by the scope's
/// own redefinition of it where the scope has one.
fn shadows(
    binds: &HashMap<Id<Entry>, Id<Entry>>,
    overrides: &[HashMap<Id<Entry>, Id<Entry>>],
) -> Vec<HashMap<Id<Entry>, Id<Entry>>> {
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
    shadows: &[HashMap<Id<Entry>, Id<Entry>>],
    hooks: &[Vec<Id<Entry>>],
    passes: &[Pass],
) -> (Vec<u64>, Vec<u8>, Vec<bool>) {
    let count = registry.len() + defs.len();
    let mut calls: Vec<Vec<Id<Entry>>> = vec![Vec::new(); count];
    for (at, def) in defs.iter().enumerate() {
        def.calls(&mut |c| calls[registry.len() + at].push(c));
    }
    for (at, f) in registry.table.iter().enumerate() {
        calls[at].extend(&hooks[usize::from(f.slot)]);
    }
    for (&of, &to) in shadows.iter().flatten() {
        calls[of.index()].push(to);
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
                let (a, f) = reach[c.index()];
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
            used |= reach[c.index()].0;
            todo.push(c);
        });
    }
    while let Some(c) = todo.pop() {
        if !std::mem::replace(&mut reached[c.index()], true) {
            todo.extend(&calls[c.index()]);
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
}
