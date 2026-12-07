use crate::sentinel::config::Budget;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::base::error::Error;
use crate::base::id::Id;
use crate::exec::store::{EDGES, FAILURES, INPUTS, PARSED, Pos, ROWS, Read, SET, SHAPES, TEXTS};
use crate::pattern::{self, Shapes, Slots, Tpl};
use crate::plan::{
    Case, Cases, Def, IndexRule, Limit, Node as PlanNode, OpId, Plan, Program, Walk,
};
use crate::program::checks::{cancelled_tags, pattern_of, when_of};
use crate::program::expr::{Expr, Lambda, Scope, Tables, word};
use crate::program::host::{Entry, Registration, Registry, SETS, Static, Step};
use crate::program::image::Runtime;
use crate::program::{Cache, DataSpec, Match, Reasons, Roles, Template, TreeSets};
use crate::syntax::Parsed;
use crate::syntax::parse::{Rule, child, first, rule, text};
use crate::syntax::read::{
    Modules, alternatives, expression, line, lines, signature, stage_name, stage_rules,
};
use crate::syntax::yaml::{
    self, BOOL, ENTRY, MAP, SEQ, STR, check, entries, fail, flag, get, locate, str, strs,
};
use crate::tree::Node;
use crate::tree::symbols::{Declared, Symbols, TreeSet, Vocab};
use crate::tree::value::{Val, Vals};
use crate::tree::{EDGE_ATTRIBUTES, EdgeAttribute, EdgeKind};

type R<T> = Result<T, Error>;
type Map = HashMap<Id<Entry>, Id<Entry>>;
const MAX_PASSES: usize = 64;

/// What validation and layout need to know of a phase; the plan keeps only its node and program.
struct Phase {
    name: String,
    walks: TreeSets,
    reads: TreeSets,
    builds: bool,
    writes: bool,
    parses: bool,
    limit: Option<Limit>,
    program: Program,
    needs: Option<Vec<u16>>,
    used: Uses,
}

impl Phase {
    fn per_tree(&self, input: Id<TreeSet>) -> bool {
        self.walks == TreeSets::only(input) && self.reads == TreeSets::default()
    }
}

type Arity = HashMap<String, (u16, usize)>;
type Body = Vec<(Option<Parsed>, Parsed)>;

fn err<T>(code: &'static str, why: impl Into<String>) -> R<T> {
    Err(Error::new(code, why))
}

fn within(src: &str) -> impl Fn(Error) -> Error + '_ {
    move |e| e.context(format_args!("{src:?}"))
}

fn pick<T: Copy>(n: Node<'_>, code: &'static str, table: &[(&str, T)], what: String) -> R<T> {
    let value = yaml::text(n);
    match table.iter().find(|(name, _)| *name == value) {
        Some(&(_, t)) => Ok(t),
        None => Err(fail(n, code, format!("{what}: unknown {value}"))),
    }
}

fn number(n: u32) -> Expr {
    Expr::Lit(Val::Int(n).one())
}

fn dict<'a>(n: Node<'a>, key: &str) -> Vec<(&'a str, Node<'a>)> {
    let mut out: Vec<_> = get(n, key).into_iter().flat_map(entries).collect();
    out.sort_by_key(|(k, _)| *k);
    out.dedup_by_key(|(k, _)| *k);
    out
}

fn field(n: Option<Node<'_>>, key: &str) -> Option<String> {
    n.and_then(|n| get(n, key)).and_then(str).map(str::to_owned)
}

/// The config's budgets, resolved once per region, and the keys the regions named.
struct Budgets<'a> {
    set: &'a BTreeMap<String, Budget>,
    named: RefCell<BTreeSet<String>>,
}

impl Budgets<'_> {
    fn limit(&self, n: Option<Node<'_>>, default: &str, region: &str) -> Option<Limit> {
        let limit = |key: &str| {
            let name = field(n, key)?;
            let budget = self.set.get(&name).copied();
            self.named.borrow_mut().insert(name);
            budget
        };
        let (label, tree, scope) = (field(n, "label"), limit("tree"), limit("scope"));
        let set = label.is_some() || tree.is_some() || scope.is_some() || !default.is_empty();
        set.then(|| Limit {
            label: Box::leak(label.unwrap_or_else(|| region.into()).into_boxed_str()),
            tree,
            scope,
            reason: field(n.and_then(|n| get(n, "exhausted")), "fail_input"),
        })
    }

    fn check(&self) -> R<()> {
        match self.set.keys().find(|k| !self.named.borrow().contains(*k)) {
            Some(key) => err(
                "unknown_budget",
                format!("budget {key}: no region names it"),
            ),
            None => Ok(()),
        }
    }
}

fn reasons(n: Option<Node<'_>>) -> Reasons {
    Reasons {
        unread: field(n, "unread").unwrap_or_default(),
        killed: (n.into_iter().flat_map(|n| dict(n, "killed")))
            .map(|(k, v)| (k.to_owned(), yaml::text(v).to_owned()))
            .collect(),
        other: field(n, "other").unwrap_or_default(),
    }
}

fn function(n: Node<'_>) -> R<(Option<String>, String)> {
    let parsed = yaml::rule(Rule::function, "function", n, yaml::text(n))?;
    let mut parts = parsed.top().children().map(|p| text(p).to_owned());
    Ok(match parts.next() {
        Some(module) => (
            Some(module),
            parts.next().expect("a module path names a function"),
        ),
        None => (None, text(parsed.top()).to_owned()),
    })
}

fn phases<'a>(p: Node<'a>) -> impl Iterator<Item = Node<'a>> {
    get(p, "phases").into_iter().flat_map(|n| n.children())
}

fn name_of(n: Node<'_>) -> &str {
    get(n, "name").and_then(str).unwrap_or_default()
}

pub(crate) fn declare(
    symbols: &Symbols,
    modules: &Modules,
    instances: &[(&str, &str)],
) -> R<Declared> {
    let p = modules.pipeline;
    let attributes = dict(p, "edge_attributes");
    if attributes.len() > EDGE_ATTRIBUTES {
        return Err(fail(
            p,
            "too_many_edge_attributes",
            format!("pipeline.yaml declares more than {EDGE_ATTRIBUTES} edge attributes"),
        ));
    }
    let edge_attributes = (attributes.into_iter())
        .map(|(name, kind)| {
            let table = [("node", true), ("symbol", false)];
            Ok(EdgeAttribute {
                name: name.to_owned(),
                node: pick(
                    kind,
                    "unknown_attribute_type",
                    &table,
                    format!("edge attribute {name}: type"),
                )?,
            })
        })
        .collect::<R<_>>()?;
    let tree_sets: Vec<TreeSet> = (dict(p, "tree_sets").into_iter())
        .map(|(name, kind)| {
            let table = [("per_input", 0), ("whole", 1), ("failures", 2)];
            let at = format!("tree set {name}: kind");
            let kind = pick(kind, "unknown_tree_set_kind", &table, at)?;
            Ok(TreeSet {
                name: name.to_owned(),
                per_input: kind == 0,
                failures: kind == 2,
                of: None,
            })
        })
        .collect::<R<_>>()?;
    let mut tree_sets = tree_sets;
    for &(name, of) in instances {
        let at = (tree_sets.iter())
            .position(|s| s.name == of && s.whole())
            .ok_or_else(|| {
                fail(
                    p,
                    "not_whole_tree_set",
                    format!("{name}: {of} is not a whole tree set"),
                )
            })?;
        tree_sets.push(TreeSet {
            name: name.to_owned(),
            per_input: false,
            failures: false,
            of: Some(Id::new(at as u32)),
        });
    }
    if tree_sets.iter().filter(|s| s.per_input).count() != 1 {
        return Err(fail(
            p,
            "per_input_count",
            "pipeline.yaml declares one per_input tree set",
        ));
    }
    let declared = Declared {
        edges: Default::default(),
        edge_attributes,
        tree_sets,
        kinds: Vec::new(),
    };
    for e in strs(get(p, "edges")) {
        declared.edges.intern(e);
    }
    let mut kinds = Vec::new();
    for kind in strs(get(p, "kinds")) {
        let kind = usize::from(symbols.kinds.intern(kind));
        kinds.resize(kinds.len().max(kind + 1), false);
        kinds[kind] = true;
    }
    Ok(Declared { kinds, ..declared })
}

pub(crate) fn build(
    symbols: &Symbols,
    owned: Declared,
    modules: &Modules,
    registered: Vec<Registration>,
    budgets: &BTreeMap<String, Budget>,
) -> R<(Plan, Runtime)> {
    let budgets = Budgets {
        set: budgets,
        named: RefCell::default(),
    };
    let declared = &owned;
    let p = modules.pipeline;
    let mut registry = Registry::new(registered);
    bind_cache(p, &mut registry)?;
    let shared = modules.data(&modules.shared)?;
    let settings = (modules.sets.iter())
        .map(|(order, _)| modules.data(order))
        .collect::<R<Vec<_>>>()?;
    let names: BTreeSet<&String> = std::iter::once(&shared)
        .chain(&settings)
        .flat_map(|d| d.keys())
        .collect();
    let ids = (names.iter().enumerate())
        .map(|(at, &n)| (n.clone(), at as u16))
        .collect();
    let data = (settings.iter())
        .map(|values| {
            (names.iter())
                .map(|&name| {
                    let mut out = Vals::new();
                    if let Some(spec) = values.get(name) {
                        data_vals(spec, symbols, declared, &mut out);
                    }
                    out
                })
                .collect()
        })
        .collect();
    let enclosing = (strs(get(p, "scopes")).into_iter())
        .map(|k| symbols.kinds.intern(k))
        .collect();
    let roles = (registry.modules.iter())
        .map(|m| bind_roles(p, symbols, m.name, m.kinds, m.tags))
        .collect::<R<Vec<_>>>()?;
    let mount = (registry.modules.iter().zip(&roles))
        .find(|(m, _)| m.name == "core")
        .map_or(0, |(_, r)| r.kinds[0]);
    let tables = Tables::new();
    let vocab = Vocab { symbols, declared };
    let c = Compiler::new(
        &registry, modules, &ids, &settings, vocab, &tables, &budgets,
    )?;
    let mut defs = Vec::new();
    let overrides = c.defs(&mut defs)?;
    let hooks = c.hooks()?;
    let calls = def_calls(&defs, &tables.lambdas.borrow());
    let kinds: Vec<Uses> = (defs.iter())
        .map(|d| {
            let (lambdas, sites) = (tables.lambdas.borrow(), tables.sites.borrow());
            uses(
                &registry,
                &lambdas,
                &sites,
                d.cases.list.iter().map(|c| &**c),
            )
        })
        .collect();
    let mut phases_of = Vec::new();
    for n in phases(p) {
        phases_of.push(c.phase(n, &overrides, &hooks, &calls, &kinds)?);
    }
    let rules = c.indexers()?;
    let guards = (modules.guards.iter())
        .map(|when| when.iter().map(|&n| c.guard(n)).collect::<R<Vec<_>>>())
        .collect::<R<Vec<_>>>()?;
    drop(c);
    let guards = match get(p, "guards").and_then(str) {
        None if !guards.is_empty() => {
            return err(
                "guards_need_set",
                "modules carry guards, so pipeline.yaml names the guards tree set",
            );
        }
        None => None,
        Some(name) => Some((
            declared.tree_set(name).ok_or_else(|| {
                Error::new("unknown_tree_set", format!("guards: no tree set {name}"))
            })?,
            guards,
        )),
    };
    validate(&phases_of, declared)?;
    let mut indexes: Vec<Vec<IndexRule>> = (0..tables.indexes.borrow().len())
        .map(|_| Vec::new())
        .collect();
    for (id, rule) in rules {
        indexes[id as usize].push(rule);
    }
    let parse = budgets.limit(get(p, "parse"), "parse", "parse");
    let passes = get(p, "max_passes").and_then(|m| yaml::text(m).parse().ok());
    let mut plan = Plan {
        defs,
        indexes,
        passes: passes.unwrap_or(MAX_PASSES),
        ..Plan::default()
    };
    lay_out(&mut plan, phases_of, declared, parse);
    budgets.check()?;
    let sets = (settings.iter())
        .map(|values| {
            (names.iter())
                .map(|&name| {
                    let texts = values.get(name).map(DataSpec::texts).unwrap_or_default();
                    let found = |k: u32| k != 0;
                    crate::pattern::DataSet {
                        kinds: (texts.iter().map(|t| symbols.kinds.get(t)))
                            .filter(|&k| found(k.into()))
                            .collect(),
                        syms: (texts.iter().map(|t| symbols.syms.get(t)))
                            .filter(|&s| found(s))
                            .collect(),
                    }
                })
                .collect()
        })
        .collect();
    let runtime = Runtime {
        registry,
        data,
        sets,
        enclosing,
        roles,
        hooks,
        mount,
        guards,
        settings,
        failures: reasons(get(p, "failures")),
        regexes: tables.regexes.into_inner(),
        lambdas: tables.lambdas.into_inner(),
        sites: tables.sites.into_inner(),
        declared: owned,
    };
    Ok((plan, runtime))
}

fn def_calls(defs: &[Def], lambdas: &[Lambda]) -> Vec<Vec<Id<Entry>>> {
    (defs.iter())
        .map(|d| {
            let mut out = Vec::new();
            for c in d.cases.list.iter() {
                c.body.calls(lambdas, &mut |f| out.push(f));
                if let Some(g) = &c.guard {
                    g.calls(lambdas, &mut |f| out.push(f));
                }
            }
            out
        })
        .collect()
}

/// What cases touch beyond their tree: the edge kinds a native that writes output emits and one
/// that does not follows, an argument the compiler cannot see being every kind, and the indexes
/// they select by tree region.
#[derive(Clone, Default)]
struct Uses {
    emits: u64,
    follows: u64,
    selects: BTreeSet<(u32, u32)>,
}

impl Uses {
    fn add(&mut self, o: &Uses) {
        self.emits |= o.emits;
        self.follows |= o.follows;
        self.selects.extend(&o.selects);
    }
}

fn uses<'c>(
    registry: &Registry,
    lambdas: &[Lambda],
    sites: &[Box<[Static]>],
    cases: impl Iterator<Item = &'c Case>,
) -> Uses {
    let walk = |e: &Expr, out: &mut Uses| {
        e.visit(lambdas, &mut |e| {
            let Expr::Call { f, site, .. } = e else {
                return;
            };
            let Some(entry) = registry.def_of(*f).is_none().then(|| registry.function(*f)) else {
                return;
            };
            let statics = &sites[*site as usize];
            let region = (statics.iter()).find_map(|s| match s {
                Static::Set(set) => Some(SETS + set.get()),
                _ => None,
            });
            for s in statics.iter() {
                match *s {
                    Static::Edge(kind) if entry.writes.is_empty() => out.follows |= 1 << kind.0,
                    Static::Edge(kind) => out.emits |= 1 << kind.0,
                    Static::Step(Step::Edge(kind, _)) => out.follows |= 1 << kind.0,
                    Static::Step(Step::Index(ix)) => {
                        out.selects.insert((region.unwrap_or(0), ix));
                    }
                    _ => {}
                }
            }
        })
    };
    let mut out = Uses::default();
    for c in cases {
        walk(&c.body, &mut out);
        if let Some(g) = &c.guard {
            walk(g, &mut out);
        }
        if let Some((kind, _)) = c.pattern.as_ref().and_then(|m| m.edge) {
            out.follows |= 1 << kind.0;
        }
    }
    out
}

/// Chains the phases: fetch and parse, the per-tree phases, fetch set members and settle, the rest;
/// then ranks the nodes into SCCs by the edge kinds they emit and follow.
fn lay_out(plan: &mut Plan, phases: Vec<Phase>, declared: &Declared, parse: Option<Limit>) {
    let input = declared.input_set();
    let split = (phases.iter().position(|ph| !ph.per_tree(input))).unwrap_or(phases.len());
    let count = declared.tree_sets.len() as u32;
    let trees = |sets: TreeSets, at: Pos, shape: bool| -> Vec<Read> {
        let all = (0..count).filter(|&k| sets.has(Id::new(k)));
        let bases: &[u16] = if shape { &[SET, SHAPES] } else { &[SET] };
        all.flat_map(|k| {
            bases.iter().map(move |b| Read {
                res: b + k as u16,
                at,
            })
        })
        .collect()
    };
    let edges = |kinds: u64| -> Vec<Read> {
        (0..64u16)
            .filter(|k| kinds >> k & 1 == 1)
            .map(|k| Read::whole(EDGES + k))
            .collect()
    };
    let inputs = TreeSets::only(input);
    let derived = TreeSets(((1u64 << count) - 1) & !inputs.0);
    let node = |name: &str, op, reads, writes, limit| PlanNode {
        name: name.into(),
        op,
        reads,
        writes,
        needs: None,
        limit,
        selects: Box::default(),
        waits: Box::default(),
        last: Box::default(),
    };
    let (all, own) = (Read::whole, Read::own);
    plan.nodes.push(node(
        "read",
        OpId::Read,
        vec![all(INPUTS), own(PARSED)],
        vec![all(TEXTS), all(FAILURES)],
        None,
    ));
    let mut writes = trees(inputs, Pos::All, true);
    writes.push(all(FAILURES));
    plan.nodes.push(node(
        "parse",
        OpId::Parse,
        vec![all(TEXTS), own(PARSED)],
        writes,
        parse,
    ));
    let phases_count = phases.len();
    for (k, ph) in phases.into_iter().enumerate() {
        if k == split {
            sets(plan, derived, &trees);
        }
        let open = k < split;
        let reading = !open && !ph.writes;
        let mut reads = match open {
            true => [trees(inputs, Pos::All, false), vec![own(PARSED)]].concat(),
            false => trees(ph.walks, Pos::Own, false),
        };
        if reading || !open && !ph.used.selects.is_empty() {
            reads.extend(trees(ph.walks, Pos::All, false));
        }
        if !open {
            reads.extend(trees(ph.reads, Pos::All, false));
        }
        let mut writes = edges(ph.used.emits);
        writes.push(all(ROWS));
        match reading {
            true => reads.extend(edges(ph.used.follows)),
            false => writes.extend(trees(
                if open { inputs } else { ph.walks },
                Pos::Own,
                ph.builds,
            )),
        }
        let program = plan.programs.len() as u16;
        plan.programs.push(ph.program);
        plan.nodes.push(PlanNode {
            needs: ph.needs.map(Into::into),
            selects: ph.used.selects.into_iter().collect(),
            ..node(&ph.name, OpId::Walk(program), reads, writes, ph.limit)
        });
    }
    if split == phases_count {
        sets(plan, derived, &trees);
    }
    plan.rank();
}

fn sets(plan: &mut Plan, derived: TreeSets, trees: &dyn Fn(TreeSets, Pos, bool) -> Vec<Read>) {
    let node = |name: &str, op, reads, writes| PlanNode {
        name: String::from(name),
        op,
        reads,
        writes,
        needs: None,
        limit: None,
        selects: Box::default(),
        waits: Box::default(),
        last: Box::default(),
    };
    plan.nodes.push(node(
        "read sets",
        OpId::Read,
        vec![Read::own(INPUTS)],
        vec![Read::whole(TEXTS), Read::whole(FAILURES)],
    ));
    let mut reads = trees(TreeSets(!derived.0), Pos::All, false);
    reads.extend([Read::whole(TEXTS), Read::whole(FAILURES)]);
    plan.nodes.push(node(
        "sets",
        OpId::Sets,
        reads,
        trees(derived, Pos::All, true),
    ));
}

fn validate(phases: &[Phase], declared: &Declared) -> R<()> {
    let phase = |k: usize| &phases[k];
    let input = declared.input_set();
    for k in 0..phases.len() {
        let phase = phase(k);
        let fail = |code, why: &str| err(code, format!("phase {}: {why}", phase.name));
        let shared = phase.reads.0 & phase.walks.0 != 0;
        let declared_sets: BTreeSet<Id<TreeSet>> = (phase.walks.iter())
            .map(|s| declared.tree_sets[s.index()].of.unwrap_or(s))
            .collect();
        match (declared_sets.len(), shared, phase.writes) {
            (0, _, _) => fail("walks_nothing", "walks no trees")?,
            (_, true, true) => fail(
                "writes_shared_reads",
                "writes trees that its other walks read",
            )?,
            (2.., false, _) => fail("writes_many_sets", "writes trees, so it walks one tree set")?,
            _ => {}
        }
    }
    let late = |k: usize, set| phase(k).walks.has(set) && phase(k).builds;
    let split = (0..phases.len())
        .position(|k| !phase(k).per_tree(input))
        .unwrap_or(phases.len());
    for range in [0..split, split..phases.len()] {
        for set in (0..declared.tree_sets.len()).map(|s| Id::new(s as u32)) {
            let Some(at) = range
                .clone()
                .find(|&k| phase(k).walks.has(set) && !phase(k).builds)
            else {
                continue;
            };
            if let Some(k) = (at..range.end).find(|&k| late(k, set)) {
                return err(
                    "build_after_freeze",
                    format!(
                        "phase {} builds or parses trees after phase {} froze them",
                        phase(k).name,
                        phase(at).name
                    ),
                );
            }
        }
    }
    for k in (0..phases.len()).filter(|&k| phase(k).parses) {
        let walks = phase(k).walks.0;
        if let Some(first) = (0..k).find(|&j| phase(j).walks.0 & walks != 0) {
            return err(
                "parse_after_first_phase",
                format!(
                    "phase {} parses trees, but its mounts would miss phase {}",
                    phase(k).name,
                    phase(first).name
                ),
            );
        }
    }
    match (split..phases.len()).find(|&k| late(k, declared.input_set())) {
        Some(k) => err(
            "build_after_shared_read",
            format!(
                "phase {} builds trees after a phase that reads more than one tree",
                phase(k).name
            ),
        ),
        None => Ok(()),
    }
}

fn data_vals(spec: &DataSpec, symbols: &Symbols, declared: &Declared, out: &mut Vals) {
    match spec {
        DataSpec::Bool(true) => out.push(Val::Sym(symbols.syms.intern("true"))),
        DataSpec::Bool(false) => {}
        DataSpec::Num(n) => out.push(Val::Int(*n)),
        DataSpec::Str(s) => out.push(match declared.is_kind(symbols.kinds.get(s)) {
            false => Val::Sym(symbols.syms.intern(s)),
            true => Val::Kind(symbols.kinds.get(s)),
        }),
        DataSpec::List(items) => items
            .iter()
            .for_each(|i| data_vals(i, symbols, declared, out)),
    }
}

fn reserved(registry: &Registry, name: &String, params: &[String]) -> R<()> {
    let native = |n: &&String| n.as_str() == "super" || registry.table.iter().any(|f| f.name == *n);
    match std::iter::once(name).chain(params).find(native) {
        Some(taken) => err(
            "reserved_name",
            format!("{taken} is a native function and cannot be redefined"),
        ),
        None => Ok(()),
    }
}

fn bind_cache(p: Node<'_>, registry: &mut Registry) -> R<()> {
    let Some(bound) = get(p, "modules") else {
        return Ok(());
    };
    for (module, roles) in entries(bound) {
        for (name, policy) in dict(roles, "cache") {
            let id = registry.lookup(module, name).ok_or_else(|| {
                fail(
                    policy,
                    "unknown_function",
                    format!("cache: no function {module}.{name}"),
                )
            })?;
            registry.table[id.index()].cache = cache(policy)?;
        }
    }
    Ok(())
}

fn bind_roles(
    p: Node<'_>,
    symbols: &Symbols,
    user: &str,
    kinds: &[&str],
    tags: &[&str],
) -> R<Roles> {
    let bound = get(p, "modules").and_then(|m| get(m, user));
    let at = bound.unwrap_or(p);
    let pick = |what: &str, role: &str| match bound
        .and_then(|b| get(b, what))
        .and_then(|m| get(m, role))
        .and_then(str)
    {
        Some(name) => Ok(name),
        None => Err(fail(
            at,
            "role_not_bound",
            format!(
                "{user}: {} role {role} is not bound",
                &what[..what.len() - 1]
            ),
        )),
    };
    let declared = strs(get(p, "kinds"));
    let kinds = (kinds.iter())
        .map(|role| match pick("kinds", role)? {
            kind if declared.contains(&kind) => Ok(symbols.kinds.intern(kind)),
            kind => Err(fail(
                at,
                "unknown_kind",
                format!("{user}: kind {kind} is not in pipeline.yaml kinds"),
            )),
        })
        .collect::<R<_>>()?;
    let tags = (tags.iter())
        .map(|role| Ok(symbols.syms.intern(pick("tags", role)?)))
        .collect::<R<_>>()?;
    Ok(Roles { kinds, tags })
}

fn cache(v: Node<'_>) -> R<Cache> {
    match (v.kind(), yaml::text(v)) {
        (STR, "off") | (BOOL, "false") => Ok(Cache::Off),
        (STR, "on") | (BOOL, "true") => Ok(Cache::On),
        (_, s) => Err(fail(v, "bad_cache", format!("cache: {s} is not off or on"))),
    }
}

fn body(e: Node<'_>) -> R<(Body, Cache)> {
    let mut body = first(e);
    let mut found = Cache::default();
    if body.is(MAP) && get(body, "body").is_some() {
        check(body, "body")?;
        if let Some(keep) = get(body, "keep").filter(|k| str(*k) != Some("tree")) {
            return Err(fail(
                keep,
                "bad_keep",
                format!("keep: {} is not tree", yaml::text(keep)),
            ));
        }
        if let Some(c) = get(body, "cache") {
            found = cache(c)?;
        }
        body = get(body, "body").expect("checked");
    }
    let cases = match body.kind() {
        STR => vec![(None, expression(body)?)],
        MAP => (body.children())
            .map(|key| {
                let v = first(key);
                match v.is(STR) {
                    true => Ok(lines(key)?
                        .into_iter()
                        .map(|l| Ok((Some(l), expression(v)?)))
                        .collect::<R<Vec<_>>>()?),
                    false => Err(fail(v, "bad_case", "a case is pattern: expression")),
                }
            })
            .collect::<R<Vec<Vec<_>>>>()?
            .into_iter()
            .flatten()
            .collect(),
        _ => {
            return Err(fail(
                body,
                "bad_define",
                "expected an expression or a map of cases",
            ));
        }
    };
    Ok((cases, found))
}

fn calls_super(cases: &Body) -> bool {
    let calls = |p: &Parsed| {
        p.root().descendants().any(|n| {
            rule(n) == Rule::call && {
                let path = first(n);
                rule(path) == Rule::name && text(path) == "super"
            }
        })
    };
    (cases.iter()).any(|(rule, value)| calls(value) || rule.as_ref().is_some_and(calls))
}

fn expressions(scope: &Scope, value: Node<'_>, out: &mut Vec<Expr>) -> R<()> {
    match value.kind() {
        STR => out.push(expr(scope, &expression(value)?)?),
        SEQ => value
            .children()
            .try_for_each(|item| expressions(scope, item, out))?,
        _ => {
            return Err(fail(
                value,
                "bad_value",
                "a value is an expression or a list of them",
            ));
        }
    }
    Ok(())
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

/// For each function and def, the module slots whose flow state it can reach, and which
/// functions the phase's rules reach at all.
fn reach(
    registry: &Registry,
    defs: &[Vec<Id<Entry>>],
    shadows: &[Map],
    hooks: &[Vec<Id<Entry>>],
    rules: &[Id<Entry>],
) -> (Vec<u64>, Vec<bool>) {
    let base = registry.table.len();
    let count = base + defs.len();
    let mut calls: Vec<Vec<Id<Entry>>> = vec![Vec::new(); count];
    for (at, def) in defs.iter().enumerate() {
        calls[base + at].extend(def);
    }
    for (at, f) in registry.table.iter().enumerate() {
        calls[at].extend(&hooks[usize::from(f.slot)]);
    }
    for (&of, &to) in shadows.iter().flatten() {
        calls[of.index()].push(to);
    }
    let mut flow: Vec<u64> = (0..count)
        .map(|at| match registry.table.get(at) {
            Some(f) if f.reads_state() => 1 << f.slot,
            _ => 0,
        })
        .collect();
    let mut changed = true;
    while std::mem::take(&mut changed) {
        for at in 0..count {
            let found = calls[at].iter().fold(flow[at], |f, c| f | flow[c.index()]);
            changed |= found != flow[at];
            flow[at] = found;
        }
    }
    let (mut reached, mut todo) = (vec![false; count], rules.to_vec());
    while let Some(c) = todo.pop() {
        if !std::mem::replace(&mut reached[c.index()], true) {
            todo.extend(&calls[c.index()]);
        }
    }
    (flow, reached)
}

pub(crate) struct Written<'p> {
    pub(crate) entry: Node<'p>,
    pub(crate) rule: Parsed,
    pub(crate) rewrite: Option<Parsed>,
    pub(crate) origin: String,
    repeat: bool,
    owner: Option<u8>,
    shapes: &'p Shapes,
}

impl Written<'_> {
    fn fail(&self) -> impl Fn(Error) -> Error + '_ {
        move |e| locate(self.entry)(within(self.rule.src())(e).context(&self.origin))
    }
}

/// One pass's compiled cases, before the scan node holds them.
struct Rules {
    cases: Vec<Case>,
    repeat: bool,
    tags: bool,
    parses: bool,
}

struct Compiler<'a> {
    registry: &'a Registry,
    m: &'a Modules<'a>,
    modules: Vec<String>,
    data: &'a HashMap<String, u16>,
    values: &'a [BTreeMap<String, DataSpec>],
    defs: Arity,
    phased: Vec<(String, usize)>,
    locals: Vec<Arity>,
    symbols: &'a Symbols,
    declared: &'a Declared,
    tables: &'a Tables,
    budgets: &'a Budgets<'a>,
}

impl<'a> Compiler<'a> {
    fn new(
        registry: &'a Registry,
        m: &'a Modules<'a>,
        data: &'a HashMap<String, u16>,
        values: &'a [BTreeMap<String, DataSpec>],
        vocab: Vocab<'a>,
        tables: &'a Tables,
        budgets: &'a Budgets<'a>,
    ) -> R<Self> {
        let mut defs: Arity = HashMap::new();
        let mut next = 0u16;
        for (_, e) in m.defines(&m.shared) {
            let (_, name, params, _) = signature(e).map_err(locate(e))?;
            reserved(registry, &name, &params).map_err(locate(e))?;
            defs.insert(name, (next, params.len()));
            next += 1;
        }
        let mut phased = Vec::new();
        for phase in phases(m.pipeline) {
            for (name, to) in dict(phase, "define") {
                if defs.contains_key(name) {
                    continue;
                }
                let (module, target) = function(to)?;
                let arity = match &module {
                    Some(module) => registry
                        .lookup(module, &target)
                        .map(|id| registry.function(id).sig.len()),
                    None => defs.get(&target).map(|&(_, arity)| arity),
                };
                let Some(arity) = arity else {
                    return Err(fail(
                        to,
                        "unknown_function",
                        format!(
                            "phase {}: define {name}: no function {target}",
                            name_of(phase)
                        ),
                    ));
                };
                defs.insert(name.to_owned(), (next, arity));
                phased.push((name.to_owned(), arity));
                next += 1;
            }
        }
        let mut locals = Vec::new();
        for (order, _) in &m.sets {
            let mut own = HashMap::new();
            for (module, e) in m.defines(order) {
                if m.shared.contains(&module) {
                    continue;
                }
                let (_, name, params, _) = signature(e).map_err(locate(e))?;
                reserved(registry, &name, &params).map_err(locate(e))?;
                if !defs.contains_key(&name) {
                    own.insert(name, (next, params.len()));
                }
                next += 1;
            }
            locals.push(own);
        }
        Ok(Self {
            modules: registry.modules.iter().map(|m| m.name.to_owned()).collect(),
            registry,
            m,
            data,
            values,
            defs,
            phased,
            locals,
            symbols: vocab.symbols,
            declared: vocab.declared,
            tables,
            budgets,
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
            tables: self.tables,
            effects,
            shared,
            renames: &[],
        }
    }

    fn core(&self, name: &str, args: Vec<Expr>, statics: Vec<Static>) -> Expr {
        let f = self.registry.lookup("core", name);
        Expr::Call {
            f: f.expect("the core module declares the rule writes"),
            direct: false,
            args: args.into(),
            site: self.tables.site(statics),
        }
    }

    fn bound(&self, slots: &[&Slots]) -> Box<[(u16, u16)]> {
        let mut out: Vec<(u16, u16)> = (self.data.iter())
            .flat_map(|(name, &at)| {
                let name = format!("%{name}");
                slots.iter().filter_map(move |s| Some((s.get(&name)?, at)))
            })
            .collect();
        out.sort_unstable();
        out.dedup();
        out.into()
    }

    fn union(&self, parts: Vec<Expr>) -> Expr {
        self.scope(&RefCell::new(Slots::new()), false, None, None)
            .union(parts)
    }

    fn sugar(&self, name: &str, args: Vec<Expr>, statics: Vec<Static>) -> Expr {
        let f = self.registry.lookup("std", name);
        Expr::Call {
            f: f.expect("the std module is mounted"),
            direct: false,
            args: args.into(),
            site: self.tables.site(statics),
        }
    }

    fn matcher(
        &self,
        pattern: Node<'_>,
        src: &str,
        owner: Option<u8>,
        params: &[String],
    ) -> R<Match> {
        let owners = match owner {
            Some(at) => &self.values[usize::from(at)..=usize::from(at)],
            None => self.values,
        };
        let texts = |name: &str| -> Vec<String> {
            (owners.iter().filter_map(|v| v.get(name)))
                .flat_map(DataSpec::texts)
                .collect()
        };
        let data = |name: &str| Some((*self.data.get(name)?, texts(name)));
        let mut slots = Slots::params(params);
        let pat = pattern::pattern(pattern, &mut slots, self.symbols, &data)?;
        let Some((depth, filter)) = pattern::anchor_kinds(&pat) else {
            return err("bad_anchor", "must match a node kind or capture $ROOT");
        };
        let named = |d: &u16| self.data.iter().find(|&(_, at)| at == d).map(|(n, _)| n);
        let bound = (filter.data.iter().filter_map(named))
            .flat_map(|n| texts(n))
            .map(|t| self.symbols.kinds.get(&t));
        let mut kinds: Vec<u16> = filter.kinds.iter().copied().chain(bound).collect();
        kinds.sort_unstable();
        kinds.dedup();
        if kinds.is_empty() || filter.negate {
            kinds = vec![0];
        }
        Ok(Match {
            src: src.into(),
            pat,
            depth,
            kinds,
            slots,
            edge: None,
        })
    }

    fn guard(&self, n: Node<'_>) -> R<Match> {
        let parsed = line(n).map_err(locate(n))?;
        (self.matcher(parsed.top(), parsed.src(), None, &[])).map_err(locate(n))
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

    fn defs(&self, defs: &mut Vec<Def>) -> R<Vec<Map>> {
        let mut latest = Arity::new();
        self.walk(
            &self.m.shared,
            &[],
            None,
            &mut latest,
            defs,
            &mut Map::new(),
        )?;
        for (name, arity) in &self.phased {
            let slots = (*arity).max(1);
            let _ = slots;
            let at = define(
                defs,
                self.m.sets.len(),
                name.clone(),
                Cache::Off,
                Vec::new(),
                false,
            );
            latest.insert(name.clone(), (at, *arity));
        }
        let mut overrides = Vec::new();
        for (at, (order, _)) in self.m.sets.iter().enumerate() {
            let (mut own, mut chain) = (Map::new(), latest.clone());
            let owner = Some(at as u8);
            self.walk(order, &self.m.shared, owner, &mut chain, defs, &mut own)?;
            overrides.push(own);
        }
        Ok(overrides)
    }

    fn walk(
        &self,
        order: &[usize],
        skip: &[usize],
        owner: Option<u8>,
        chain: &mut Arity,
        defs: &mut Vec<Def>,
        own: &mut Map,
    ) -> R<()> {
        let mut seen: HashMap<String, usize> = HashMap::new();
        for (m, e) in self.m.defines(order) {
            let path = self.m.path(m);
            let at =
                |err: Error| locate(e)(err.context(format!("{path}: define {}", yaml::text(e))));
            let (replaces, name, params, whole) = signature(e).map_err(at)?;
            let (cases, cache) = body(e).map_err(at)?;
            match seen.get(&name) {
                Some(&other) if !replaces && !calls_super(&cases) => {
                    return Err(fail(
                        e,
                        "define_needs_override",
                        format!(
                            "{path}: define {name}: {} defines it already; say `override {name}` to replace it",
                            self.m.name(other)
                        ),
                    ));
                }
                None if replaces => {
                    return Err(fail(
                        e,
                        "override_of_nothing",
                        format!("{path}: define {name}: overrides no definition"),
                    ));
                }
                _ => {}
            }
            seen.insert(name.clone(), m);
            if skip.contains(&m) {
                continue;
            }
            let origin = self.m.origin(m);
            let shared = match chain.get(&name) {
                Some(&(_, arity)) if arity != params.len() => {
                    return Err(fail(
                        e,
                        "override_keeps_arity",
                        format!("{origin}: define {name} takes {arity} parameters"),
                    ));
                }
                found => found.copied(),
            };
            let at = |err: Error| locate(e)(err.context(format_args!("{origin}: define {name}")));
            let compiled = self.def(&params, &cases, owner, shared, &at)?;
            let label = match owner {
                Some(_) => format!("{name} ({origin})"),
                None => name.clone(),
            };
            let id = define(defs, self.m.sets.len(), label, cache, compiled, whole);
            if let Some(&(base, _)) = self.defs.get(&name) {
                own.insert(self.registry.def_id(base), self.registry.def_id(id));
            }
            chain.insert(name, (id, params.len()));
        }
        Ok(())
    }

    fn def(
        &self,
        params: &[String],
        cases: &Body,
        owner: Option<u8>,
        shared: Option<(u16, usize)>,
        at: &dyn Fn(Error) -> Error,
    ) -> R<Vec<Case>> {
        let mut compiled = Vec::new();
        for (rule, value) in cases {
            let rule = rule.as_ref();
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
            let m = (pattern.map(|(p, r)| self.matcher(p, r.src(), owner, params)))
                .transpose()
                .map_err(in_rule)?;
            let own = m
                .as_ref()
                .map_or_else(|| Slots::params(params), |m| m.slots.clone());
            let cell = RefCell::new(own);
            let scope = self.scope(&cell, false, shared, owner);
            let guard = rule.and_then(when_of).map(|w| scope.expr(w));
            let guard = guard.transpose().map_err(in_rule)?;
            let value = scope
                .expr(value.top())
                .map_err(|e| in_rule(within(value.src())(e)))?;
            compiled.push(Case {
                group: 0,
                owner,
                pattern: m.map(std::sync::Arc::new),
                guard,
                body: value,
                slots: cell.borrow().len().max(params.len()).max(1),
                stop: false,
                templates: Box::new([]),
                data: self.bound(&[&cell.borrow()]),
                target: None,
            });
        }
        Ok(compiled)
    }

    fn phase(
        &self,
        n: Node<'_>,
        overrides: &[Map],
        hooks: &[Vec<Id<Entry>>],
        def_calls: &[Vec<Id<Entry>>],
        def_uses: &[Uses],
    ) -> R<Phase> {
        let name = name_of(n);
        let named = |what: &str, word: &str| match get(n, what) {
            None => Ok(false),
            Some(v) => pick(
                v,
                "unknown_phase_setting",
                &[(word, true)],
                format!("phase {name}: {what}"),
            ),
        };
        let post = named("order", "children_first")?;
        let defines = self.defines(n, name)?;
        let shared = self.m.stages(&self.m.shared, name)?;
        let sets = (self.m.sets.iter())
            .map(|(order, walked)| match walked.contains(&name) {
                true => self.m.stages(order, name),
                false => Ok(Vec::new()),
            })
            .collect::<R<Vec<_>>>()?;
        let all = || shared.iter().chain(sets.iter().flatten());
        let grouped = all().all(|(_, s)| s.is(ENTRY));
        if !grouped && all().any(|(_, s)| s.is(ENTRY)) {
            return Err(fail(
                n,
                "mixed_sections",
                format!("phase {name}: a phase's sections are all groups or all passes"),
            ));
        }
        let mut passes: Vec<(usize, bool, Rules)> = Vec::new();
        if grouped {
            let mut stages = Vec::new();
            for (at, own) in sets.iter().enumerate() {
                let own = own.iter().filter(|(m, _)| !self.m.shared.contains(m));
                stages.extend(own.map(|&(m, s)| (m, s, Some(at as u8))));
            }
            stages.extend(shared.iter().map(|&(m, s)| (m, s, None)));
            let rules = self.pass(name, &stages)?;
            passes.push((usize::MAX, false, rules));
        } else {
            for (at, stages) in sets.iter().enumerate() {
                for &(m, s) in stages {
                    let rules = self.pass(name, &[(m, s, Some(at as u8))])?;
                    passes.push((at, flag(s, "mounted"), rules));
                }
            }
        }
        let shadows = shadows(&defines, overrides);
        let mut called = Vec::new();
        for (_, _, rules) in &passes {
            for c in &rules.cases {
                let lambdas = self.tables.lambdas.borrow();
                c.body.calls(&lambdas, &mut |id| called.push(id));
                if let Some(g) = &c.guard {
                    g.calls(&lambdas, &mut |id| called.push(id));
                }
            }
        }
        let (_, reached) = reach(self.registry, def_calls, &shadows, hooks, &called);
        let own = passes.iter().flat_map(|(_, _, r)| r.cases.iter());
        let mut used = uses(
            self.registry,
            &self.tables.lambdas.borrow(),
            &self.tables.sites.borrow(),
            own,
        );
        for (d, u) in def_uses.iter().enumerate() {
            if reached[self.registry.def_id(d as u16).index()] {
                used.add(u);
            }
        }
        for (called, _) in &self.phased {
            let id = self.registry.def_id(self.defs[called].0);
            if reached[id.index()] && !defines.contains_key(&id) {
                return Err(fail(
                    n,
                    "undefined_in_phase",
                    format!(
                        "phase {name}: its rules call {called}, which the phase does not define"
                    ),
                ));
            }
        }
        let tree_sets = |key: &str| {
            let list = get(n, key);
            (strs(list).into_iter()).try_fold(TreeSets::default(), |sets, set| {
                match self.declared.tree_set(set) {
                    Some(set) => Ok(TreeSets(sets.0 | self.declared.with_instances(set).0)),
                    None => Err(fail(
                        list.unwrap_or(n),
                        "unknown_tree_set",
                        format!("phase {name}: unknown tree set: {set}"),
                    )),
                }
            })
        };
        let parses = passes.iter().any(|(_, _, r)| r.parses);
        let built = |r: &Rules| r.cases.iter().any(|c| !c.templates.is_empty());
        let builds = flag(n, "builds") || parses || passes.iter().any(|(_, _, r)| built(r));
        let writes = builds || passes.iter().any(|(_, _, r)| r.tags);
        let mut program = Program {
            cap: MAX_PASSES,
            shadows,
            ..Program::default()
        };
        let mut needs = Some(Vec::new());
        for (set, mounted, rules) in passes {
            let cases = Cases::new(rules.cases, self.m.sets.len());
            needs = needs.zip(cases.needs()).map(|(mut n, k)| {
                n.extend_from_slice(k);
                n
            });
            let at = program.walks.len();
            program.walks.push(Walk {
                post,
                repeat: rules.repeat,
                cases,
            });
            match set {
                usize::MAX => (0..sets.len())
                    .for_each(|r| program.by_rules.entry((r, false)).or_default().push(at)),
                set => program.by_rules.entry((set, mounted)).or_default().push(at),
            }
        }
        if let Some(n) = &mut needs {
            n.sort_unstable();
            n.dedup();
        }
        Ok(Phase {
            name: name.to_owned(),
            walks: tree_sets("walks")?,
            reads: tree_sets("reads")?,
            builds,
            writes,
            parses,
            limit: self.budgets.limit(get(n, "budget"), "", name),
            program,
            needs,
            used,
        })
    }

    fn defines(&self, n: Node<'_>, phase: &str) -> R<Map> {
        let registry = self.registry;
        let mut defines = Map::new();
        for (name, to) in dict(n, "define") {
            let fail = |code, why: String| {
                Err(fail(
                    to,
                    code,
                    format!("phase {phase}: define {name}: {why}"),
                ))
            };
            let (def, arity) = self.defs[name];
            let (module, target) = function(to)?;
            let (id, takes) = match module {
                Some(module) => match registry.lookup(&module, &target) {
                    None => {
                        return fail("unknown_function", format!("no function {module}.{target}"));
                    }
                    Some(id) if !registry.function(id).writes.is_empty() => {
                        return fail(
                            "function_has_effects",
                            format!("{module}.{target} has effects"),
                        );
                    }
                    Some(id) => (id, registry.function(id).sig.len()),
                },
                None => match self.defs.get(&target) {
                    None => return fail("unknown_definition", format!("no definition {target}")),
                    Some(&(at, takes)) => (registry.def_id(at), takes),
                },
            };
            if takes != arity {
                return fail(
                    "definition_arity",
                    format!("{name} takes {arity} arguments, {target} takes {takes}"),
                );
            }
            defines.insert(registry.def_id(def), id);
        }
        Ok(defines)
    }

    fn written(
        &self,
        phase: &str,
        m: usize,
        stage: Node<'a>,
        owner: Option<u8>,
    ) -> R<Vec<Written<'a>>> {
        let name = stage_name(stage, phase);
        let origin = match stage.is(MAP) {
            true => format!("{}: {phase}: stage {name}", self.m.origin(m)),
            false => format!("{}: {phase}", self.m.origin(m)),
        };
        let Some(rules) = stage_rules(stage) else {
            return Ok(Vec::new());
        };
        let group = stage.is(ENTRY);
        let mut out = Vec::new();
        for entry in self.m.pairs(&origin, m, rules, 0)? {
            let ctx = |err: Error| {
                locate(entry)(err).context(format!("{origin}: {:?}", yaml::text(entry)))
            };
            let rules = lines(entry).map_err(ctx)?;
            let value = first(entry);
            let rewrite = match (group, str(value)) {
                (true, _) => None,
                (false, Some(src)) => {
                    Some(yaml::rule(Rule::rewrite, "rewrite", value, src).map_err(ctx)?)
                }
                (false, None) => {
                    return Err(ctx(fail(
                        value,
                        "bad_rewrite",
                        "a rewrite is pattern: template",
                    )));
                }
            };
            out.extend(rules.into_iter().map(|rule| Written {
                entry,
                rule,
                rewrite: rewrite.clone(),
                origin: origin.clone(),
                repeat: stage.is(MAP) && flag(stage, "repeat"),
                owner,
                shapes: self.m.shapes(owner, m),
            }));
        }
        if !group {
            cancelled_tags(name, &out)?;
        }
        Ok(out)
    }

    fn pass(&self, phase: &str, stages: &[(usize, Node<'a>, Option<u8>)]) -> R<Rules> {
        let mut groups: Vec<(Option<&str>, Vec<Written>)> = Vec::new();
        for &(m, stage, owner) in stages {
            let written = self.written(phase, m, stage, owner)?;
            match stage.is(ENTRY) {
                false => groups.extend(written.into_iter().map(|w| (None, vec![w]))),
                true => {
                    let name = Some(stage_name(stage, phase));
                    let at = match groups.iter().position(|(g, _)| *g == name) {
                        Some(at) => at,
                        None => {
                            groups.push((name, Vec::new()));
                            groups.len() - 1
                        }
                    };
                    groups[at].1.extend(written);
                }
            }
        }
        let mut rules = Rules {
            cases: Vec::new(),
            repeat: (stages.iter()).any(|(_, s, _)| s.is(MAP) && flag(*s, "repeat")),
            tags: false,
            parses: false,
        };
        for (group, (_, written)) in groups.into_iter().enumerate() {
            for w in &written {
                let Some(pattern) = pattern_of(&w.rule) else {
                    return Err(w.fail()(Error::new(
                        "wildcard_outside_definition",
                        "`_` matches only in a definition",
                    )));
                };
                if child(w.rule.root(), Rule::step).is_some() && w.rewrite.is_some() {
                    return Err(w.fail()(Error::new(
                        "edges_outside_group",
                        "only a group rule follows edges",
                    )));
                }
                let case = self.case(w, pattern, group as u16, &mut rules)?;
                rules.cases.push(case);
            }
        }
        Ok(rules)
    }

    fn case(&self, w: &Written, pattern: Node<'_>, group: u16, rules: &mut Rules) -> R<Case> {
        let owner = w.owner;
        let in_rule = w.fail();
        let mut m = (self.matcher(pattern, w.rule.src(), owner, &[])).map_err(&in_rule)?;
        let guard_slots = RefCell::new(m.slots.clone());
        let guard = when_of(&w.rule).map(|e| self.scope(&guard_slots, true, None, owner).expr(e));
        let guard = guard.transpose().map_err(&in_rule)?;
        let cell = RefCell::new(guard_slots.borrow().clone());
        let mut made = Vec::new();
        let mut targets = None;
        let (value, stop) = match &w.rewrite {
            Some(value) => {
                let in_value = |e: Error| in_rule(within(value.src())(e));
                let value = self
                    .rewrite(value, owner, &cell, w.shapes, &mut made, &mut rules.tags)
                    .map_err(in_value)?;
                if w.repeat && made.iter().any(|t| !t.replace) {
                    return Err(in_value(Error::new(
                        "repeat_appends",
                        "a repeat stage cannot append",
                    )));
                }
                (value, made.iter().any(|t| t.replace))
            }
            None => {
                let step = (child(w.rule.root(), Rule::step))
                    .map(|step| {
                        let lacking = child(step, Rule::lacking).map(|l| text(first(l)));
                        let edge = self.edge_step(text(first(step)), lacking)?;
                        let target = step.children().last().expect("a step names its target");
                        Ok::<_, Error>((edge, cell.borrow_mut().slot(text(target))))
                    })
                    .transpose()
                    .map_err(&in_rule)?;
                let value = (self.values_of(first(w.entry), &cell, owner)).map_err(&in_rule)?;
                let value = match step {
                    Some(((kind, lacking), target)) => {
                        m.edge = Some((kind, lacking));
                        targets = Some(target);
                        value
                    }
                    None => value,
                };
                (value, false)
            }
        };
        let parse = self.registry.lookup("core", "parse");
        value.calls(&self.tables.lambdas.borrow(), &mut |f| {
            rules.parses |= Some(f) == parse
        });
        let slots = cell.borrow().len();
        Ok(Case {
            group,
            owner,
            pattern: Some(std::sync::Arc::new(m)),
            guard,
            body: value,
            slots,
            stop,
            templates: made.into_iter().map(std::sync::Arc::new).collect(),
            data: self.bound(&[&cell.borrow()]),
            target: targets,
        })
    }

    fn rewrite(
        &self,
        value: &Parsed,
        owner: Option<u8>,
        slots: &RefCell<Slots>,
        shapes: &Shapes,
        templates: &mut Vec<Template>,
        tagged: &mut bool,
    ) -> R<Expr> {
        let top = value.top();
        if rule(top) == Rule::expr {
            return self.scope(slots, true, None, owner).expr(top);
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
        let scope = self.scope(slots, false, None, owner);
        let mut text_of =
            |n: Node<'_>, renames: &[(&str, &str)]| Scope { renames, ..scope }.expr(n);
        let names = slots.borrow().clone();
        let tpls: Vec<(Tpl<Expr>, Vec<Expr>)> = (tpls.into_iter())
            .map(|t| pattern::template(t, &names, self.symbols, shapes, &mut text_of))
            .filter_map(Result::transpose)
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
                    _ => Expr::Lit(
                        Val::Sym(self.symbols.syms.intern(text(part).trim_matches('\''))).one(),
                    ),
                };
                *tagged = true;
                tags.push((self.symbols.syms.intern(key), val));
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
                writes.push(self.core(
                    "set_tag",
                    vec![number(key), on.clone(), Expr::Var(0), val],
                    vec![Static::None; 4],
                ));
            }
        }
        for (tpl, lists) in tpls {
            let mut args = vec![number(templates.len() as u32), Expr::Var(0)];
            args.extend(tags.iter().map(|(_, val)| val.clone()));
            let texts = tpl.texts().into_iter().cloned().collect::<Vec<_>>();
            let lists = (names.len(), texts.len(), lists);
            args.extend(texts);
            args.extend(lists.2);
            let statics = vec![Static::None; args.len()];
            writes.push(self.core("build", args, statics));
            templates.push(Template {
                lists: (lists.0, lists.1),
                tpl,
                replace,
                unique: unique.take(),
                tags: tags.iter().map(|(key, _)| *key).collect(),
                tag_on,
            });
        }
        Ok(self.union(writes))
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

    fn values_of(&self, value: Node<'_>, slots: &RefCell<Slots>, owner: Option<u8>) -> R<Expr> {
        let scope = self.scope(slots, true, None, owner);
        let mut parts = Vec::new();
        match value.kind() {
            MAP => {
                for (kind, spec) in entries(value) {
                    match spec.kind() {
                        SEQ => {
                            for item in spec.children() {
                                parts.push(self.edge(kind, item, &scope)?);
                            }
                        }
                        _ => parts.push(self.edge(kind, spec, &scope)?),
                    }
                }
            }
            _ => expressions(&scope, value, &mut parts)?,
        }
        Ok(self.union(parts))
    }

    fn edge(&self, kind: &str, value: Node<'_>, scope: &Scope) -> R<Expr> {
        let field = |v: Node<'_>| match v.kind() {
            STR => expression(v),
            _ => Err(fail(v, "bad_edge", "an edge field is an expression")),
        };
        let (mut to, mut from, mut attributes) = (None, None, Vec::new());
        match value.kind() {
            STR => to = Some(field(value)?),
            MAP => {
                for (key, v) in entries(value) {
                    match key {
                        "to" => to = Some(field(v)?),
                        "from" => from = Some(field(v)?),
                        _ => attributes.push((key, field(v)?)),
                    }
                }
            }
            _ => {
                return Err(fail(
                    value,
                    "bad_edge",
                    "an edge is an expression or a map of to, from and attributes",
                ));
            }
        }
        let to = to.ok_or_else(|| fail(value, "edge_needs_to", "an edge needs to:"))?;
        let (kind, _) = self.edge_step(kind, None)?;
        let declared = &self.declared.edge_attributes;
        let mut attrs: Vec<Option<&Parsed>> = vec![None; declared.len()];
        for (name, value) in &attributes {
            let Some(slot) = self.declared.edge_attribute(name) else {
                return err("unknown_edge_field", format!("unknown edge field {name}"));
            };
            attrs[slot] = Some(value);
        }
        let to = expr(scope, &to)?;
        let from = match &from {
            Some(from) => expr(scope, from)?,
            None => {
                let scope = self.sugar(
                    "reach",
                    vec![
                        Expr::Var(0),
                        Expr::none(),
                        Expr::none(),
                        Expr::none(),
                        Expr::none(),
                        Expr::none(),
                    ],
                    vec![
                        Static::None,
                        Static::Step(Step::Scope),
                        Static::None,
                        Static::Number(1),
                        Static::None,
                        Static::None,
                    ],
                );
                Expr::Or(Box::new(scope), Box::new(Expr::Var(0)))
            }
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
                None => Ok(Expr::none()),
                Some(value) => match literal(value) {
                    Some(name) if !attribute.node => {
                        Ok(Expr::Lit(Val::Sym(self.symbols.syms.intern(&name)).one()))
                    }
                    _ => Ok(match target {
                        Some(slot) => self.lambda(Some(slot), expr(scope, value)?),
                        None => expr(scope, value)?,
                    }),
                },
            })
            .collect::<R<Vec<_>>>()?;
        let statics = std::iter::once(Static::Edge(kind))
            .chain(std::iter::repeat_n(Static::None, 2 + values.len()))
            .collect();
        let args = [Expr::none(), from, to].into_iter().chain(values).collect();
        Ok(self.core("edge", args, statics))
    }

    fn lambda(&self, param: Option<u16>, body: Expr) -> Expr {
        self.scope(&RefCell::new(Slots::new()), false, None, None)
            .lambda(param, body)
    }

    fn indexers(&self) -> R<Vec<(u32, IndexRule)>> {
        let indexes = self.tables.indexes.borrow().clone();
        let mut out = Vec::new();
        for (id, index) in indexes.iter().enumerate() {
            let (pattern, key) = &index.label;
            let fail = |e: Error| e.context(format_args!("index {pattern}"));
            for alt in alternatives(pattern) {
                let parsed =
                    crate::syntax::parse::parse(Rule::line, "rule", &alt, None).map_err(fail)?;
                let at = (self.matcher(parsed.top(), &alt, None, &[])).map_err(fail)?;
                let slots = RefCell::new(at.slots.clone());
                let key = match (&index.key, key) {
                    (Some(e), Some(src)) => (self.scope(&slots, false, None, index.owner))
                        .expr(e.top())
                        .map_err(|e| fail(within(src)(e)))?,
                    _ if at.slots.len() > 1 => Expr::Var(1),
                    _ => Expr::Var(0),
                };
                let data = self.bound(&[&slots.borrow()]);
                out.push((
                    id as u32,
                    IndexRule {
                        pattern: at,
                        key,
                        data,
                    },
                ));
            }
        }
        Ok(out)
    }
}

fn define(
    defs: &mut Vec<Def>,
    sets: usize,
    name: String,
    cache: Cache,
    cases: Vec<Case>,
    whole: bool,
) -> u16 {
    defs.push(Def {
        name,
        whole,
        cache,
        cases: Cases::new(cases, sets),
    });
    defs.len() as u16 - 1
}
