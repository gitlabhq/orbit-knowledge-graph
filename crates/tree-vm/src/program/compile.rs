use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::base::error::Error;
use crate::base::id::Id;
use crate::pattern::{self, Shapes, Slots, Tpl};
use crate::program::expr::{Expr, IndexSpec, Scope, bare as unwrapped, word};
use crate::program::host::{Entry, Kind, Registration, Registry};
use crate::program::{
    Budgeted, Cases, Def, Group, Indexer, Labels, MAX_FIXPOINT_ROUNDS, Match, Pass, Phase,
    Pipeline, Roles, RowShape, Template, TreeSets,
};
use crate::syntax::parse::{Rule, child, first, rule, text};
use crate::syntax::{self, DataSpec, DefBody, Pair, Parsed, Placed, Program, Rules, Section};
use crate::tree::Node;
use crate::tree::symbols::{Declared, Symbols, TreeSet, Vocab};
use crate::tree::value::{Val, Vals};
use crate::tree::{EDGE_ATTRIBUTES, EdgeAttribute, EdgeKind};

type R<T> = Result<T, Error>;
type Map = HashMap<Id<Entry>, Id<Entry>>;
type Arity = HashMap<String, (u16, usize)>;
type Chain<'a> = HashMap<&'a str, (u16, usize)>;
type Tables = HashMap<String, (u16, Vec<String>)>;

fn err<T>(code: &'static str, why: impl Into<String>) -> R<T> {
    Err(Error::new(code, why))
}

fn within(src: &str) -> impl Fn(Error) -> Error + '_ {
    move |e| e.context(format_args!("{src:?}"))
}

fn pick<T: Copy>(
    code: &'static str,
    table: &[(&str, T)],
    value: &str,
    fail: impl FnOnce() -> String,
) -> R<T> {
    match table.iter().find(|(name, _)| *name == value) {
        Some(&(_, t)) => Ok(t),
        None => err(code, fail()),
    }
}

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

impl Pipeline {
    pub(crate) fn declare(symbols: &Symbols, program: &Program) -> R<Declared> {
        let spec = &program.pipeline;
        if spec.edge_attributes.len() > EDGE_ATTRIBUTES {
            return err(
                "too_many_edge_attributes",
                format!("pipeline.yaml declares more than {EDGE_ATTRIBUTES} edge attributes"),
            );
        }
        let edge_attributes = (spec.edge_attributes.iter())
            .map(|(name, kind)| {
                let node = pick(
                    "unknown_attribute_type",
                    &[("node", true), ("symbol", false)],
                    kind,
                    || format!("edge attribute {name}: unknown type {kind}"),
                )?;
                Ok(EdgeAttribute {
                    name: name.clone(),
                    node,
                })
            })
            .collect::<R<_>>()?;
        let tree_sets: Vec<TreeSet> = (spec.tree_sets.iter())
            .map(|(name, kind)| {
                let per_input = pick(
                    "unknown_tree_set_kind",
                    &[("per_input", true), ("whole", false)],
                    kind,
                    || format!("tree set {name}: unknown kind {kind}"),
                )?;
                Ok(TreeSet {
                    name: name.clone(),
                    per_input,
                })
            })
            .collect::<R<_>>()?;
        if tree_sets.iter().filter(|s| s.per_input).count() != 1 {
            return err(
                "per_input_count",
                "pipeline.yaml declares one per_input tree set",
            );
        }
        let declared = Declared {
            edges: Default::default(),
            edge_attributes,
            tree_sets,
            kinds: Vec::new(),
        };
        spec.edges.iter().for_each(|e| _ = declared.edges.intern(e));
        let mut kinds = Vec::new();
        for kind in spec
            .kinds
            .iter()
            .map(|k| usize::from(symbols.kinds.intern(k)))
        {
            kinds.resize(kinds.len().max(kind + 1), false);
            kinds[kind] = true;
        }
        Ok(Declared { kinds, ..declared })
    }

    pub(crate) fn build(
        symbols: &Symbols,
        declared: &Declared,
        program: &Program,
        modules: Vec<Registration>,
    ) -> R<Self> {
        let registry = Registry::new(modules);
        let spec = &program.pipeline;
        let names: BTreeSet<&String> = std::iter::once(&program.shared)
            .chain(&program.sets)
            .flat_map(|f| f.data.keys())
            .collect();
        let ids = (names.iter().enumerate())
            .map(|(at, &n)| (n.clone(), at as u16))
            .collect();
        let settings: Vec<_> = program.sets.iter().map(|s| s.data.clone()).collect();
        let values: Vec<Vec<Vals>> = (settings.iter())
            .map(|data| {
                (names.iter())
                    .map(|&name| {
                        let mut out = Vals::new();
                        if let Some(spec) = data.get(name) {
                            data_vals(spec, symbols, declared, &mut out);
                        }
                        out
                    })
                    .collect()
            })
            .collect();
        let enclosing: Vec<u16> = spec
            .scopes
            .iter()
            .map(|k| symbols.kinds.intern(k))
            .collect();
        let roles = (registry.modules.iter())
            .map(|m| bind_roles(spec, symbols, m.name, m.kinds, m.tags))
            .collect::<R<Vec<_>>>()?;
        let mount = (registry.modules.iter().zip(&roles))
            .find(|(m, _)| m.name == "core")
            .map_or(0, |(_, r)| r.kinds[0]);
        let rows: Vec<RowShape> = (program.shared.rows.iter())
            .map(|(name, values)| RowShape {
                name: name.clone(),
                values: values.clone(),
            })
            .collect();
        let tables: Tables = (rows.iter().enumerate())
            .map(|(at, r)| (r.name.clone(), (at as u16, r.values.clone())))
            .collect();
        let indexes = RefCell::new(Vec::new());
        let vocab = Vocab { symbols, declared };
        let c = Compiler::new(
            &registry, program, &ids, &settings, &tables, vocab, &indexes,
        )?;
        let (defs, overrides) = c.defs()?;
        let defs: Arc<[Def]> = defs.into();
        let hooks = c.hooks()?;
        let mut phases = (spec.phases.iter())
            .map(|p| c.phase(p, &defs, &overrides, &hooks))
            .collect::<R<Vec<_>>>()?;
        let indexers: Arc<[Indexer]> = c.indexers()?.into();
        drop(c);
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
            labels: Arc::new(Labels {
                functions: Labels::functions(&registry, &defs),
                #[cfg(feature = "profile")]
                indexes: Labels::indexes(&indexers),
            }),
            registry,
            phases,
            groups,
            index_count: indexes.into_inner().len(),
            rows,
            settings,
            hooks,
            mount,
            parse: Budgeted {
                label: Box::leak(spec.parse.label.as_deref().unwrap_or("parse").into()),
                key: spec.parse.tree.clone(),
            },
            stubs: spec.stubs.clone(),
        })
    }

    pub(crate) fn validate(&self, declared: &Declared) -> R<()> {
        for phase in &self.phases {
            let fail = |code, why: &str| err(code, format!("phase {}: {why}", phase.name));
            let writes = phase.builds() || phase.passes.iter().any(|p| !p.tag_keys.is_empty());
            match (phase.walks.iter().count(), phase.shared(), writes) {
                (0, _, _) => fail("walks_nothing", "walks no trees")?,
                (_, true, true) => fail(
                    "writes_shared_reads",
                    "writes trees that its other walks read",
                )?,
                (2.., false, _) => {
                    fail("writes_many_sets", "writes trees, so it walks one tree set")?
                }
                _ if phase.builds() && phase.reads != TreeSets::default() => fail(
                    "build_reads_other_sets",
                    "builds or parses trees, so it reads no other tree set",
                )?,
                _ => {}
            }
        }
        for (at, g) in self.groups.iter().enumerate() {
            let overlaps =
                |o: &&Group| o.phases.start < g.phases.end && g.phases.start < o.phases.end;
            if let Some(other) = self.groups[..at].iter().find(overlaps) {
                return err(
                    "groups_share_phase",
                    format!("groups {} and {} share a phase", other.name, g.name),
                );
            }
        }
        let grouped = |p: &Phase| {
            let at = self.phases.iter().position(|q| std::ptr::eq(q, p));
            (self.groups.iter()).any(|g| at.is_some_and(|at| g.phases.contains(&at)))
        };
        let late = |p: &Phase, set| p.walks.has(set) && p.builds() && !grouped(p);
        let (own, rest) = self.split();
        for phases in [own, rest] {
            for set in (0..declared.tree_sets.len()).map(|s| Id::new(s as u32)) {
                let Some(at) = phases.iter().position(|p| p.walks.has(set) && !p.builds()) else {
                    continue;
                };
                if let Some(late) = phases[at..].iter().find(|p| late(p, set)) {
                    return err(
                        "build_after_freeze",
                        format!(
                            "phase {} builds or parses trees after phase {} froze them",
                            late.name, phases[at].name
                        ),
                    );
                }
            }
        }
        match rest.iter().find(|p| late(p, declared.input_set())) {
            Some(late) => err(
                "build_after_shared_read",
                format!(
                    "phase {} builds trees after a phase that reads more than one tree",
                    late.name
                ),
            ),
            None => Ok(()),
        }
    }
}

fn data_vals(spec: &DataSpec, symbols: &Symbols, declared: &Declared, out: &mut Vals) {
    match spec {
        DataSpec::Bool(b) => out.push(Val::Bool(*b)),
        DataSpec::Num(n) => out.push(Val::Sym(*n)),
        DataSpec::Str(s) => out.push(match declared.is_kind(symbols.kinds.get(s)) {
            false => Val::Sym(symbols.syms.intern(s)),
            true => Val::Kind(symbols.kinds.get(s)),
        }),
        DataSpec::List(items) => items
            .iter()
            .for_each(|i| data_vals(i, symbols, declared, out)),
    }
}

fn group(spec: &syntax::Group, phases: &[Phase]) -> R<Group> {
    let name = &spec.name;
    if spec.until != "stable" {
        return err(
            "unknown_until",
            format!("group {name}: unknown until: {}", spec.until),
        );
    }
    let at = |phase: &String| match phases.iter().position(|p| &p.name == phase) {
        Some(at) => Ok(at),
        None => err(
            "unknown_phase",
            format!("group {name}: unknown phase: {phase}"),
        ),
    };
    let (Some(first), Some(last)) = (spec.phases.first(), spec.phases.last()) else {
        return err(
            "group_loops_nothing",
            format!("group {name} loops no phases"),
        );
    };
    let (start, end) = (at(first)?, at(last)? + 1);
    if !phases[start..end.max(start)]
        .iter()
        .map(|p| &p.name)
        .eq(&spec.phases)
    {
        return err(
            "group_phases_apart",
            format!("group {name}: its phases run next to each other in pipeline order"),
        );
    }
    let max_passes = spec.max_passes.unwrap_or(MAX_FIXPOINT_ROUNDS as usize);
    Ok(Group {
        name: name.clone(),
        phases: start..end,
        max_passes,
    })
}

fn bind_roles(
    spec: &syntax::Pipeline,
    symbols: &Symbols,
    user: &str,
    kinds: &[&str],
    tags: &[&str],
) -> R<Roles> {
    let empty = syntax::Roles::default();
    let bound = spec.modules.get(user).unwrap_or(&empty);
    let pick = |map: &'_ BTreeMap<String, String>, role: &str, what: &str| match map.get(role) {
        Some(name) => Ok(name.clone()),
        None => err(
            "role_not_bound",
            format!("{user}: {what} role {role} is not bound"),
        ),
    };
    let kinds = (kinds.iter())
        .map(|role| match pick(&bound.kinds, role, "kind")? {
            kind if spec.kinds.contains(&kind) => Ok(symbols.kinds.intern(&kind)),
            kind => err(
                "unknown_kind",
                format!("{user}: kind {kind} is not in pipeline.yaml kinds"),
            ),
        })
        .collect::<R<_>>()?;
    let tags = (tags.iter())
        .map(|role| Ok(symbols.syms.intern(&pick(&bound.tags, role, "tag")?)))
        .collect::<R<_>>()?;
    Ok(Roles { kinds, tags })
}

#[derive(Clone, Copy)]
enum Body<'p> {
    Rewrite(&'p Parsed, &'p Section),
    Group(&'p syntax::Value),
}

#[derive(Clone, Copy)]
struct Written<'p> {
    rule: &'p Parsed,
    origin: &'p str,
    text: &'p str,
    body: Body<'p>,
}

impl<'p> Written<'p> {
    fn of<V>(pair: &'p Pair<V>, body: Body<'p>) -> Self {
        Self {
            rule: &pair.rule,
            origin: &pair.origin,
            text: &pair.text,
            body,
        }
    }

    fn fail(self) -> impl Fn(Error) -> Error + 'p {
        move |e| within(self.rule.src())(e).context(self.origin)
    }
}

struct Compiler<'a> {
    registry: &'a Registry,
    program: &'a Program,
    modules: Vec<String>,
    data: &'a HashMap<String, u16>,
    values: &'a [BTreeMap<String, DataSpec>],
    defs: Arity,
    phased: Vec<(String, usize)>,
    locals: Vec<Arity>,
    symbols: &'a Symbols,
    declared: &'a Declared,
    indexes: &'a RefCell<Vec<IndexSpec>>,
    tables: &'a Tables,
}

impl<'a> Compiler<'a> {
    fn new(
        registry: &'a Registry,
        program: &'a Program,
        data: &'a HashMap<String, u16>,
        values: &'a [BTreeMap<String, DataSpec>],
        tables: &'a Tables,
        vocab: Vocab<'a>,
        indexes: &'a RefCell<Vec<IndexSpec>>,
    ) -> R<Self> {
        let mut defs: Arity = HashMap::new();
        for (at, d) in program.shared.defs.iter().enumerate() {
            defs.insert(d.name.clone(), (at as u16, d.params.len()));
        }
        let mut next = program.shared.defs.len() as u16;
        let mut phased = Vec::new();
        for phase in &program.pipeline.phases {
            for (name, to) in &phase.define {
                if defs.contains_key(name) {
                    continue;
                }
                let arity = match &to.module {
                    Some(module) => (registry.lookup(module, &to.name))
                        .map(|id| registry.function(id).sig.len()),
                    None => defs.get(&to.name).map(|&(_, arity)| arity),
                };
                let Some(arity) = arity else {
                    let (phase, to) = (&phase.name, &to.name);
                    return err(
                        "unknown_function",
                        format!("phase {phase}: define {name}: no function {to}"),
                    );
                };
                defs.insert(name.clone(), (next, arity));
                phased.push((name.clone(), arity));
                next += 1;
            }
        }
        let mut locals = Vec::new();
        for set in &program.sets {
            let mut own = HashMap::new();
            for d in &set.defs {
                if !defs.contains_key(&d.name) {
                    own.insert(d.name.clone(), (next, d.params.len()));
                }
                next += 1;
            }
            locals.push(own);
        }
        Ok(Self {
            modules: registry.modules.iter().map(|m| m.name.to_owned()).collect(),
            registry,
            program,
            data,
            values,
            defs,
            phased,
            locals,
            symbols: vocab.symbols,
            declared: vocab.declared,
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
            declared: self.declared,
            data: self.data,
            defs: &self.defs,
            locals: &self.locals,
            owner,
            indexes: self.indexes,
            tables: self.tables,
            effects,
            shared,
            renames: &[],
        }
    }

    fn core(&self, name: &str, args: Vec<Expr>) -> Expr {
        let f = self.registry.lookup("core", name);
        let f = f.expect("the core module declares the rule writes");
        Expr::Call {
            f,
            direct: false,
            args: args.into(),
        }
    }

    fn owners(&self, pattern: Node<'_>, owner: Option<u8>) -> Vec<Option<u8>> {
        let read = Cell::new(false);
        if owner.is_none() {
            let probe = |_: &str| {
                read.set(true);
                Some(Vec::new())
            };
            let _ = pattern::pattern(pattern, &mut Slots::new(), self.symbols, &probe);
        }
        match read.get() {
            true => (0..self.values.len()).map(|at| Some(at as u8)).collect(),
            false => vec![owner],
        }
    }

    fn matcher(
        &self,
        pattern: Node<'_>,
        src: &str,
        owner: Option<u8>,
        params: &[String],
    ) -> R<Match> {
        let values = owner.map_or(&self.program.shared.data, |at| {
            &self.values[usize::from(at)]
        });
        let data = |name: &str| match values.get(name) {
            None if !self.data.contains_key(name) => None,
            spec => Some(spec.map(DataSpec::texts).unwrap_or_default()),
        };
        let mut slots = Slots::params(params);
        let pat = pattern::pattern(pattern, &mut slots, self.symbols, &data)?;
        let Some((depth, filter)) = pattern::anchor_kinds(&pat) else {
            return err("bad_anchor", "must match a node kind or capture $ROOT");
        };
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

    fn hooks(&self) -> R<Vec<Vec<Id<Entry>>>> {
        let hook = |module: &str, name: &str| match self.defs.get(name) {
            Some(&(at, _)) => Ok(self.registry.def_id(at)),
            None => err(
                "unknown_definition",
                format!(
                    "module {module} calls the definition {name}, which no rule module defines"
                ),
            ),
        };
        (self.registry.modules.iter())
            .map(|m| m.defs.iter().map(|name| hook(m.name, name)).collect())
            .collect()
    }

    fn defs(&self) -> R<(Vec<Def>, Vec<Map>)> {
        let replaced = |chain: &Chain, d: &syntax::Def| match chain.get(d.name.as_str()) {
            Some(&(_, arity)) if arity != d.params.len() => err(
                "override_keeps_arity",
                format!("{}: define {} takes {arity} parameters", d.origin, d.name),
            ),
            found => Ok(found.copied()),
        };
        let mut defs = Vec::new();
        let mut latest = Chain::new();
        for d in &self.program.shared.defs {
            defs.push(self.def(d, None, replaced(&latest, d)?)?);
            latest.insert(&d.name, ((defs.len() - 1) as u16, d.params.len()));
        }
        for (name, arity) in &self.phased {
            defs.push(Def {
                name: name.as_str().into(),
                cases: Cases::new(Vec::new(), Vec::new()),
                slots: (*arity).max(1),
                cache: syntax::Cache::Off,
            });
            latest.insert(name, ((defs.len() - 1) as u16, *arity));
        }
        let mut overrides = Vec::new();
        for (at, set) in self.program.sets.iter().enumerate() {
            let (mut own, mut chain) = (Map::new(), latest.clone());
            for d in &set.defs {
                defs.push(self.def(d, Some(at as u8), replaced(&chain, d)?)?);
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

    fn def(&self, d: &syntax::Def, owner: Option<u8>, shared: Option<(u16, usize)>) -> R<Def> {
        let at = |e: Error| e.context(format_args!("{}: define {}", d.origin, d.name));
        let cases: Vec<(Option<&Parsed>, &Parsed)> = match &d.body {
            DefBody::Expr(value) => vec![(None, value)],
            DefBody::Cases(cases) => cases.iter().map(|(r, v)| (Some(r), v)).collect(),
        };
        let (mut compiled, mut slots) = (Vec::new(), d.params.len().max(1));
        for (rule, value) in cases {
            let in_rule = |e: Error| match rule {
                Some(rule) => at(within(rule.src())(e)),
                None => at(e),
            };
            if rule.is_some_and(|r| child(r.root(), Rule::step).is_some()) {
                return Err(in_rule(Error::new(
                    "edges_outside_group",
                    "only a group rule follows edges",
                )));
            }
            let pattern = rule.and_then(pattern_of).zip(rule);
            let owners = pattern.map_or(vec![owner], |(p, _)| self.owners(p, owner));
            for at in owners {
                let m = (pattern.map(|(p, r)| self.matcher(p, r.src(), at, &d.params)))
                    .transpose()
                    .map_err(in_rule)?;
                let own = m
                    .as_ref()
                    .map_or_else(|| Slots::params(&d.params), |m| m.slots.clone());
                let cell = RefCell::new(own);
                let scope = self.scope(&cell, false, shared, owner);
                let guard = rule.and_then(when_of).map(|w| scope.expr(w));
                let guard = guard.transpose().map_err(in_rule)?;
                let body = scope.expr(value.top());
                let body = body.map_err(|e| in_rule(within(value.src())(e)))?;
                slots = slots.max(cell.borrow().len());
                compiled.push((0, (m, guard, body)));
            }
        }
        let stops = vec![false; compiled.len()];
        let name = match owner {
            Some(_) => format!("{} ({})", d.name, d.origin).into(),
            None => d.name.as_str().into(),
        };
        Ok(Def {
            name,
            cases: Cases::new(compiled, stops),
            slots,
            cache: d.cache,
        })
    }

    fn phase(
        &self,
        spec: &syntax::Phase,
        defs: &Arc<[Def]>,
        overrides: &[Map],
        hooks: &[Vec<Id<Entry>>],
    ) -> R<Phase> {
        let named = |what: &str, value: Option<&str>, word: &str| match value {
            None => Ok(false),
            Some(v) => pick("unknown_phase_setting", &[(word, true)], v, || {
                format!("phase {}: unknown {what}: {v}", spec.name)
            }),
        };
        let post = named("order", spec.order.as_deref(), "children_first")?;
        let until_stable = named("until", spec.until.as_deref(), "stable")?;
        let defines = self.defines(spec)?;
        let placed = |set: &'a syntax::Set| set.phases.get(&spec.name).into_iter().flatten();
        let shared: Vec<&Placed> = placed(&self.program.shared).collect();
        let sets: Vec<Vec<&Placed>> = self
            .program
            .sets
            .iter()
            .map(|s| placed(s).collect())
            .collect();
        let is_group = |p: &&&Placed| matches!(p.section.rules, Rules::Group(_));
        let all = || shared.iter().chain(sets.iter().flatten());
        let grouped = all().all(|p| is_group(&p));
        if !grouped && all().any(|p| is_group(&p)) {
            return err(
                "mixed_sections",
                format!(
                    "phase {}: a phase's sections are all groups or all passes",
                    spec.name
                ),
            );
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
                    let list = if p.section.mounted {
                        &mut inside
                    } else {
                        &mut mine
                    };
                    list.push(passes.len() as u16);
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
                return err(
                    "undefined_in_phase",
                    format!(
                        "phase {}: its rules call {name}, which the phase does not define",
                        spec.name
                    ),
                );
            }
        }
        let tree_sets = |names: &[String]| {
            names.iter().try_fold(TreeSets::default(), |sets, name| {
                match self.declared.tree_set(name) {
                    Some(set) => Ok(TreeSets(sets.0 | TreeSets::only(set).0)),
                    None => err(
                        "unknown_tree_set",
                        format!("phase {}: unknown tree set: {name}", spec.name),
                    ),
                }
            })
        };
        let label = spec.budget.label.as_deref().unwrap_or(&spec.name);
        Ok(Phase {
            name: spec.name.clone(),
            label: Box::leak(label.into()),
            budget: spec.budget.clone(),
            walks: tree_sets(&spec.walks)?,
            reads: tree_sets(&spec.reads)?,
            input: self.declared.input_set(),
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
        })
    }

    fn defines(&self, spec: &syntax::Phase) -> R<Map> {
        let registry = self.registry;
        let mut defines = Map::new();
        for (name, to) in &spec.define {
            let fail =
                |code, why: String| err(code, format!("phase {}: define {name}: {why}", spec.name));
            let (def, arity) = self.defs[name];
            let (target, takes) = match &to.module {
                Some(module) => match registry.lookup(module, &to.name) {
                    None => {
                        return fail(
                            "unknown_function",
                            format!("no function {module}.{}", to.name),
                        );
                    }
                    Some(id) if registry.function(id).kind == Kind::Effect => {
                        return fail(
                            "function_has_effects",
                            format!("{module}.{} has effects", to.name),
                        );
                    }
                    Some(id) => (id, registry.function(id).sig.len()),
                },
                None => match self.defs.get(&to.name) {
                    None => {
                        return fail("unknown_definition", format!("no definition {}", to.name));
                    }
                    Some(&(at, takes)) => (registry.def_id(at), takes),
                },
            };
            if takes != arity {
                return fail(
                    "definition_arity",
                    format!("{name} takes {arity} arguments, {} takes {takes}", to.name),
                );
            }
            defines.insert(registry.def_id(def), target);
        }
        Ok(defines)
    }

    fn pass(&self, sections: &[(&'a Section, Option<u8>, &'a Shapes)], post: bool) -> R<Pass> {
        let mut groups: Vec<(Option<&str>, Vec<(Written, Option<u8>, &Shapes)>)> = Vec::new();
        for &(section, owner, shapes) in sections {
            match &section.rules {
                Rules::Rewrites(pairs) => {
                    cancelled_tags(section, pairs)?;
                    groups.extend(pairs.iter().map(|pair| {
                        let w = Written::of(pair, Body::Rewrite(&pair.value, section));
                        (None, vec![(w, owner, shapes)])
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
                    let cases = pairs
                        .iter()
                        .map(|p| (Written::of(p, Body::Group(&p.value)), owner, shapes));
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
            for (w, owner, shapes) in written {
                let Some(pattern) = pattern_of(w.rule) else {
                    return Err(w.fail()(Error::new(
                        "wildcard_outside_definition",
                        "`_` matches only in a definition",
                    )));
                };
                if child(w.rule.root(), Rule::step).is_some() && matches!(w.body, Body::Rewrite(..))
                {
                    return Err(w.fail()(Error::new(
                        "edges_outside_group",
                        "only a group rule follows edges",
                    )));
                }
                for owner in self.owners(pattern, owner) {
                    let (m, guard, value, stop) =
                        self.case(w, pattern, owner, shapes, cases.len(), &mut pass)?;
                    stops.push(stop);
                    cases.push((group as u16, (Some(m), guard, value)));
                }
            }
        }
        pass.cases = Cases::new(cases, stops);
        Ok(pass)
    }

    fn case(
        &self,
        w: Written,
        pattern: Node<'_>,
        owner: Option<u8>,
        shapes: &Shapes,
        case: usize,
        pass: &mut Pass,
    ) -> R<(Match, Option<Expr>, Expr, bool)> {
        let in_rule = w.fail();
        let mut m = self
            .matcher(pattern, w.rule.src(), owner, &[])
            .map_err(&in_rule)?;
        let guard_slots = RefCell::new(m.slots.clone());
        let guard = when_of(w.rule).map(|e| self.scope(&guard_slots, true, None, owner).expr(e));
        let guard = guard.transpose().map_err(&in_rule)?;
        let cell = RefCell::new(m.slots.clone());
        let (value, stop) = match w.body {
            Body::Rewrite(value, section) => {
                let in_value = |e: Error| in_rule(within(w.text)(e));
                let built = pass.templates.len();
                let value = self.rewrite(value, &m, case as u16, &cell, shapes, pass);
                let value = value.map_err(in_value)?;
                let made = &pass.templates[built..];
                if section.repeat && made.iter().any(|t| !t.replace) {
                    return Err(in_value(Error::new(
                        "repeat_appends",
                        "a repeat stage cannot append",
                    )));
                }
                (value, made.iter().any(|t| t.replace))
            }
            Body::Group(value) => {
                let step = (child(w.rule.root(), Rule::step))
                    .map(|step| {
                        let lacking = child(step, Rule::lacking).map(|l| text(first(l)));
                        let edge = self.edge_step(text(first(step)), lacking)?;
                        let target = step.children().last().expect("a step names its target");
                        Ok::<_, Error>((edge, cell.borrow_mut().slot(text(target))))
                    })
                    .transpose()
                    .map_err(&in_rule)?;
                let value = self.values_of(value, &cell, owner).map_err(&in_rule)?;
                let value = match step {
                    Some(((kind, lacking), target)) => {
                        m.edge = Some((kind, lacking));
                        Expr::Every(
                            Box::new(Expr::Edges(kind, lacking)),
                            target,
                            Box::new(value),
                        )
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

    fn rewrite(
        &self,
        value: &Parsed,
        m: &Match,
        case: u16,
        slots: &RefCell<Slots>,
        shapes: &Shapes,
        pass: &mut Pass,
    ) -> R<Expr> {
        let top = value.top();
        if rule(top) == Rule::expr {
            return self.scope(slots, true, None, m.owner).expr(top);
        }
        let (mut append, mut tpls, mut unique, mut notes) = (false, Vec::new(), None, Vec::new());
        for part in top.children() {
            match rule(part) {
                Rule::append => {
                    append = true;
                    tpls.extend(part.children());
                }
                Rule::unique => unique = Some(first(part)),
                Rule::note => notes.push(part),
                _ => tpls.push(part),
            }
        }
        let replace = !append && !tpls.is_empty();
        let scope = self.scope(slots, false, None, m.owner);
        let mut text_of =
            |n: Node<'_>, renames: &[(&str, &str)]| Scope { renames, ..scope }.expr(n);
        let tpls: Vec<Tpl<Expr>> = (tpls.into_iter())
            .map(|t| pattern::template(t, &m.slots, self.symbols, shapes, &mut text_of))
            .collect::<R<_>>()?;
        let (mut tag_on, mut tags) = (None, Vec::new());
        for note in notes {
            let mut parts = note.children();
            let key = text(parts.next().expect("a note has a key"));
            for part in parts {
                let val = match rule(part) {
                    Rule::kind => {
                        let kind = self.symbols.kinds.intern(text(part));
                        if tag_on.replace(kind).is_some_and(|k| k != kind) {
                            return err("tags_on_many_kinds", "tags go on one kind");
                        }
                        continue;
                    }
                    Rule::expr => scope.expr(part)?,
                    _ => Expr::Lit(Val::Sym(
                        self.symbols.syms.intern(text(part).trim_matches('\'')),
                    )),
                };
                let key = self.symbols.syms.intern(key);
                pass.tag_keys.push(key);
                tags.push((key, val));
            }
        }
        let mut unique = (unique.map(|p| {
            let mut slots = Slots::new();
            let pat = pattern::pattern(p, &mut slots, self.symbols, &|_| None)?;
            let Some((depth, kind)) = pattern::anchor(&pat) else {
                return err("unique_without_kind", "unique anchors at no kind");
            };
            Ok((pat, depth, kind, slots.len()))
        }))
        .transpose()?;
        let mut writes = Vec::new();
        if !replace {
            let on = number(u32::from(tag_on.unwrap_or(0)));
            for (key, val) in tags.drain(..) {
                writes.push(self.core("set_tag", vec![number(key), on.clone(), Expr::Var(0), val]));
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
        let Some(edge) = self.declared.edge_kind(kind) else {
            return err(
                "unknown_edge_kind",
                format!("edge kind {kind} is not in pipeline.yaml edges"),
            );
        };
        let symbol = |name: &str| {
            let slot = self.declared.edge_attribute(name);
            match slot.filter(|&s| !self.declared.edge_attributes[s].node) {
                Some(slot) => Ok(slot as u8),
                None => err(
                    "unknown_edge_attribute",
                    format!("{name} is not a symbol edge attribute"),
                ),
            }
        };
        Ok((edge, lacking.map(symbol).transpose()?))
    }

    fn values_of(
        &self,
        value: &syntax::Value,
        slots: &RefCell<Slots>,
        owner: Option<u8>,
    ) -> R<Expr> {
        let scope = self.scope(slots, true, None, owner);
        let parts = match value {
            syntax::Value::Edges(edges) => edges
                .iter()
                .map(|e| self.edge(e, &scope))
                .collect::<R<_>>()?,
            syntax::Value::Exprs(values) => {
                values.iter().map(|v| expr(&scope, v)).collect::<R<_>>()?
            }
        };
        Ok(union(parts))
    }

    fn edge(&self, edge: &syntax::Edge, scope: &Scope) -> R<Expr> {
        let (kind, _) = self.edge_step(&edge.kind, None)?;
        let declared = &self.declared.edge_attributes;
        let mut attrs: Vec<Option<&Parsed>> = vec![None; declared.len()];
        for (name, value) in &edge.attributes {
            let Some(slot) = self.declared.edge_attribute(name) else {
                return err("unknown_edge_field", format!("unknown edge field {name}"));
            };
            attrs[slot] = Some(value);
        }
        let to = expr(scope, &edge.to)?;
        let from = match &edge.from {
            Some(from) => expr(scope, from)?,
            None => self.core("scope", vec![Expr::Var(0)]),
        };
        let literal = |value: &Parsed| {
            let name = word(value.top()).map(str::to_owned);
            name.filter(|n| n.chars().all(|c| c.is_ascii_lowercase() || c == '_'))
        };
        let symbol = |a: &EdgeAttribute, v: Option<&Parsed>| {
            !a.node && v.is_some_and(|v| literal(v).is_none())
        };
        let per_target = declared.iter().zip(&attrs).any(|(a, v)| symbol(a, *v));
        let target = per_target.then(|| scope.slots.borrow_mut().slot("TARGET"));
        let values = (declared.iter().zip(attrs))
            .map(|(attribute, value)| match value {
                None => Ok(Expr::Empty),
                Some(value) => match literal(value) {
                    Some(name) if !attribute.node => {
                        Ok(Expr::Lit(Val::Sym(self.symbols.syms.intern(&name))))
                    }
                    _ => expr(scope, value),
                },
            })
            .collect::<R<Vec<_>>>()?;
        let kind = number(u32::from(kind.0));
        let Some(slot) = target else {
            return Ok(self.core("edge", [kind, from, to].into_iter().chain(values).collect()));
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

    fn indexers(&self) -> R<Vec<Indexer>> {
        let indexes = self.indexes.borrow().clone();
        let mut out = Vec::new();
        for (id, index) in indexes.iter().enumerate() {
            let (pattern, key) = &index.label;
            let fail = |e: Error| e.context(format_args!("index {pattern}"));
            for owner in self.owners(index.pattern.top(), None) {
                let at = self
                    .matcher(index.pattern.top(), pattern, owner, &[])
                    .map_err(fail)?;
                let key_expr = match (&index.key, key) {
                    (Some(e), Some(src)) => {
                        (self.scope(&RefCell::new(at.slots.clone()), false, None, index.owner))
                            .expr(e.top())
                            .map_err(|e| fail(within(src)(e)))?
                    }
                    _ if at.slots.len() > 1 => Expr::Var(1),
                    _ => Expr::Var(0),
                };
                let label = format!("{pattern} by {}", key.as_deref().unwrap_or("$1")).into();
                out.push(Indexer {
                    at,
                    id: Id::new(id as u32),
                    key: key_expr,
                    label,
                });
            }
        }
        Ok(out)
    }
}

fn expr(scope: &Scope, value: &Parsed) -> R<Expr> {
    scope.expr(value.top()).map_err(within(value.src()))
}

fn shadows(binds: &Map, overrides: &[Map]) -> Vec<Map> {
    let none = Map::new();
    (overrides.iter().chain([&none]))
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

fn reach(
    registry: &Registry,
    defs: &[Def],
    shadows: &[Map],
    hooks: &[Vec<Id<Entry>>],
    passes: &[Pass],
) -> (Vec<u64>, Vec<u8>, Vec<bool>) {
    let base = registry.table.len();
    let count = base + defs.len();
    let mut calls: Vec<Vec<Id<Entry>>> = vec![Vec::new(); count];
    for (at, def) in defs.iter().enumerate() {
        def.calls(&mut |c| calls[base + at].push(c));
    }
    for (at, f) in registry.table.iter().enumerate() {
        calls[at].extend(&hooks[usize::from(f.slot)]);
    }
    for (&of, &to) in shadows.iter().flatten() {
        calls[of.index()].push(to);
    }
    let mut reach: Vec<(u64, u64)> = (0..count)
        .map(|at| match registry.table.get(at) {
            Some(f) => (
                1 << f.slot,
                if f.kind == Kind::Flow { 1 << f.slot } else { 0 },
            ),
            None => (0, 0),
        })
        .collect();
    let mut changed = true;
    while std::mem::take(&mut changed) {
        for at in 0..count {
            let found = calls[at].iter().fold(reach[at], |(any, flow), c| {
                let (a, f) = reach[c.index()];
                (any | a, flow | f)
            });
            changed |= found != reach[at];
            reach[at] = found;
        }
    }
    let (mut used, mut reached, mut todo) = (0u64, vec![false; count], Vec::new());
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
        .filter(|&s| used & (1 << s) != 0)
        .collect();
    (
        reach.into_iter().map(|(_, flow)| flow).collect(),
        modules,
        reached,
    )
}

fn cancelled_tags(stage: &Section, pairs: &[Pair<Parsed>]) -> R<()> {
    for (later, general) in pairs.iter().enumerate() {
        let Some(kind) = pattern_of(&general.rule).and_then(bare) else {
            continue;
        };
        if when_of(&general.rule).is_some() {
            continue;
        }
        let overwrites: Vec<_> = notes(general).into_iter().map(note_parts).collect();
        let specifics = pairs[..later]
            .iter()
            .filter(|s| pattern_of(&s.rule).and_then(anchor) == Some(kind));
        for specific in specifics {
            for (key, on, value) in notes(specific).into_iter().map(note_parts) {
                if overwrites
                    .iter()
                    .any(|&(k, o, v)| k == key && o == on && !same(v, value))
                {
                    return err(
                        "rule_order_clash",
                        format!(
                            "{}: stage {}: {:?} sets #{} on every node {:?} matches, so the earlier \
                         rule's value never stays; put the general rule first",
                            general.origin,
                            stage.name,
                            general.rule.src(),
                            key,
                            specific.rule.src()
                        ),
                    );
                }
            }
        }
    }
    Ok(())
}

fn notes(pair: &Pair<Parsed>) -> Vec<Node<'_>> {
    let top = pair.value.top();
    match rule(top) {
        Rule::build => top.children().filter(|n| rule(*n) == Rule::note).collect(),
        _ => Vec::new(),
    }
}

fn note_parts(note: Node<'_>) -> (&str, Option<&str>, Node<'_>) {
    let value = note.children().last().expect("a note has a value");
    (text(first(note)), child(note, Rule::kind).map(text), value)
}

fn same(a: Node<'_>, b: Node<'_>) -> bool {
    let (a, b) = (unwrapped(a), unwrapped(b));
    let name = |n| text(n).trim_start_matches(['@', '$']);
    let key = |n: Node<'_>| n.children().nth(1).map(|k| text(k).trim().to_owned());
    rule(a) == rule(b)
        && match rule(a) {
            Rule::note_text => text(a).trim_matches('\'') == text(b).trim_matches('\''),
            Rule::capture => name(a) == name(b),
            Rule::index => text(first(a)) == text(first(b)) && key(a) == key(b),
            _ if a.children().next().is_none() => text(a) == text(b),
            _ => {
                a.children().count() == b.children().count()
                    && a.children().zip(b.children()).all(|(x, y)| same(x, y))
            }
        }
}

fn pattern_of(line: &Parsed) -> Option<Node<'_>> {
    Some(line.top()).filter(|n| rule(*n) != Rule::wildcard)
}

fn when_of(line: &Parsed) -> Option<Node<'_>> {
    child(line.root(), Rule::expr)
}

fn anchor(p: Node<'_>) -> Option<&str> {
    fn kind(n: Node<'_>) -> Option<&str> {
        (rule(n) == Rule::kind).then(|| text(n))
    }
    match rule(p) {
        Rule::p_node => kind(first(p)),
        Rule::p_cap | Rule::p_var => match child(p, Rule::p_node) {
            Some(guard) => kind(first(guard)),
            None => {
                let mut kinds = child(p, Rule::test)?.children();
                match (kinds.next(), kinds.next()) {
                    (Some(k), None) => kind(k),
                    _ => None,
                }
            }
        },
        _ => None,
    }
}

fn bare(p: Node<'_>) -> Option<&str> {
    let items = |n: Node<'_>| {
        n.children()
            .skip(1)
            .filter(|c| rule(*c) != Rule::optional)
            .count()
    };
    match rule(p) {
        Rule::p_node if items(p) > 0 => None,
        Rule::p_cap if child(p, Rule::p_node).is_some_and(|g| items(g) > 0) => None,
        _ => anchor(p),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::syntax::parse::parse;

    fn stage(pairs: &[(&str, &str)]) -> R<()> {
        let pairs: Vec<Pair<Parsed>> = (pairs.iter())
            .map(|(rule, value)| Pair {
                rule: parse(Rule::line, "rule", rule).expect("the rule parses"),
                value: parse(Rule::rewrite, "rewrite", value).expect("the value parses"),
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
            error.message.contains("put the general rule first"),
            "{}",
            error.message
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
