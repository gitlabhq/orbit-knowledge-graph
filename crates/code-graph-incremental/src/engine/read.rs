//! Reads pipeline.yaml and the rule modules into a `spec::Program`. A rule
//! set is the modules that apply to its trees, with their imports, composed
//! in layer order: later modules override data and definitions and place
//! their stages among the earlier ones.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde_json::{Map, Value};

use super::spec::{
    Arg, DataSpec, Def, DefBody, Edge, Expr, Line, Pair, Pipeline, Placed, Program, Rewrite, Rules,
    Section, Set, Shape, Value as GroupValue,
};
use super::syntax;
use crate::error::LoadError;

type R<T> = Result<T, LoadError>;

/// The YAML a pipeline compiles from: pipeline.yaml, every module file by
/// path, and per frontend the language whose modules its trees run and
/// whether it reads files.
#[derive(Clone, Copy)]
pub struct Sources<'a> {
    pub pipeline: &'a str,
    pub modules: &'a [(&'a str, &'a str)],
    pub frontends: &'a [(Option<&'a str>, bool)],
}

/// The program, and per frontend the rule set its trees run. The family's
/// rule set, for trees that span the frontends, is the last.
pub fn program(sources: &Sources) -> R<(Program, Vec<usize>)> {
    let pipeline: Pipeline = orbit_utils::yaml::from_str(sources.pipeline)?;
    let modules = sources
        .modules
        .iter()
        .map(|(path, yaml)| Module::read(&pipeline.layers, path, yaml))
        .collect::<R<Vec<_>>>()?;
    let mut by_name = HashMap::new();
    for (at, m) in modules.iter().enumerate() {
        if let Some(other) = by_name.insert(m.name.clone(), at) {
            return Err(err(format!(
                "{} and {}: two modules named {}",
                modules[other].path, m.path, m.name
            )));
        }
    }
    let mut loader = Loader {
        modules,
        by_name,
        scopes: HashMap::new(),
    };
    let shared_roots: Vec<usize> = (0..loader.modules.len())
        .filter(|&at| loader.modules[at].applies == Applies::All)
        .collect();
    let shared_order = loader.linearize(&shared_roots)?;
    let shared = loader.compose(&shared_order, &[], false)?;
    let (mut orders, mut sets, mut of_frontend) = (Vec::new(), Vec::new(), Vec::new());
    for (language, _) in sources.frontends {
        let roots: Vec<usize> = (0..loader.modules.len())
            .filter(|&at| loader.modules[at].applies.selects(*language))
            .collect();
        let order = loader.linearize(&roots)?;
        let at = match orders.iter().position(|o| *o == order) {
            Some(at) => at,
            None => {
                sets.push(loader.compose(&order, &shared_order, false)?);
                orders.push(order);
                orders.len() - 1
            }
        };
        of_frontend.push(at);
    }
    let mut members: Vec<usize> = of_frontend
        .iter()
        .zip(sources.frontends)
        .filter(|(_, (_, reads))| *reads)
        .map(|(&at, _)| at)
        .collect();
    members.sort_unstable();
    members.dedup();
    let mut order = shared_order.clone();
    for &at in &members {
        for &m in &orders[at] {
            if !order.contains(&m) {
                order.push(m);
            }
        }
    }
    let mut family = loader.compose(&order, &shared_order, true)?;
    family.data = union_data(members.iter().map(|&at| &sets[at].data));
    sets.push(family);
    Ok((
        Program {
            pipeline,
            shared,
            sets,
        },
        of_frontend,
    ))
}

/// The family's data: each member's, lists joined without repeats, a
/// scalar the first member's.
fn union_data<'a>(
    members: impl Iterator<Item = &'a BTreeMap<String, DataSpec>>,
) -> BTreeMap<String, DataSpec> {
    let mut out: BTreeMap<String, DataSpec> = BTreeMap::new();
    for data in members {
        for (name, value) in data {
            match (out.get_mut(name), value) {
                (Some(DataSpec::List(items)), DataSpec::List(more)) => {
                    for item in more {
                        if !items.contains(item) {
                            items.push(item.clone());
                        }
                    }
                }
                (Some(_), _) => {}
                (None, _) => {
                    out.insert(name.clone(), value.clone());
                }
            }
        }
    }
    out
}

fn err(msg: impl Into<String>) -> LoadError {
    LoadError(msg.into())
}

#[derive(PartialEq)]
enum Applies {
    /// Every tree.
    All,
    /// The trees of these languages.
    Languages(Vec<String>),
    /// Only the trees of the modules that import it.
    Imported,
}

impl Applies {
    fn selects(&self, language: Option<&str>) -> bool {
        match self {
            Applies::All => true,
            Applies::Languages(names) => language.is_some_and(|l| names.iter().any(|n| n == l)),
            Applies::Imported => false,
        }
    }
}

/// A stage as a module writes it, with where it goes.
struct Stage {
    section: Section,
    before: Option<String>,
    after: Option<String>,
    replaces: bool,
}

struct Module {
    name: String,
    path: String,
    layer: String,
    rank: usize,
    applies: Applies,
    imports: Vec<String>,
    data: Map<String, Value>,
    shapes: Map<String, Value>,
    fragments: Map<String, Value>,
    defines: Map<String, Value>,
    rows: BTreeMap<String, Vec<String>>,
    stages: Map<String, Value>,
}

impl Module {
    fn read(layers: &[String], path: &str, yaml: &str) -> R<Self> {
        let at = |what: String| err(format!("{path}: {what}"));
        let mut top = match orbit_utils::yaml::from_str::<Value>(yaml)
            .map_err(|e| at(format!("yaml: {e}")))?
        {
            Value::Object(top) => top,
            _ => return Err(at("expected a mapping".into())),
        };
        let mut name = |key: &str| match top.remove(key) {
            Some(Value::String(s)) => Ok(s),
            _ => Err(at(format!("{key}: expected a name"))),
        };
        let (name, layer) = (name("module")?, name("layer")?);
        let rank = layers
            .iter()
            .position(|l| *l == layer)
            .ok_or_else(|| at(format!("layer {layer} is not in pipeline.yaml layers")))?;
        let applies = match top.remove("applies") {
            None => Applies::Imported,
            Some(Value::String(s)) if s == "all" => Applies::All,
            Some(Value::Object(mut map)) => {
                let languages = match map.remove("language") {
                    Some(Value::String(s)) => vec![s],
                    Some(list @ Value::Array(_)) => serde_json::from_value(list)
                        .map_err(|_| at("applies: language is a name or a list".into()))?,
                    _ => return Err(at("applies: expected language".into())),
                };
                if let Some(key) = map.keys().next() {
                    return Err(at(format!("applies: unknown key {key}")));
                }
                Applies::Languages(languages)
            }
            Some(_) => return Err(at("applies is all or { language: ... }".into())),
        };
        let imports = match top.remove("imports") {
            None => Vec::new(),
            Some(list) => serde_json::from_value(list)
                .map_err(|_| at("imports is a list of module names".into()))?,
        };
        let mut mapping = |key: &str| match top.remove(key) {
            None => Ok(Map::new()),
            Some(Value::Object(map)) => Ok(map),
            Some(_) => Err(at(format!("{key} is a mapping"))),
        };
        let data = mapping("data")?;
        let shapes = mapping("shapes")?;
        let fragments = mapping("fragments")?;
        let defines = mapping("define")?;
        let stages = mapping("stages")?;
        let rows = match top.remove("rows") {
            None => BTreeMap::new(),
            Some(rows) => serde_json::from_value(rows).map_err(|e| at(format!("rows: {e}")))?,
        };
        if let Some(key) = top.keys().next() {
            return Err(at(format!("unknown key {key}")));
        }
        Ok(Self {
            name,
            path: path.to_owned(),
            layer,
            rank,
            applies,
            imports,
            data,
            shapes,
            fragments,
            defines,
            rows,
            stages,
        })
    }

    fn origin(&self) -> String {
        format!("{} ({})", self.name, self.layer)
    }
}

/// What a module sees: its imports' and its own data, shapes and fragments.
#[derive(Default, Clone)]
struct Scope {
    data: BTreeMap<String, DataSpec>,
    shapes: Arc<BTreeMap<String, Shape>>,
    fragments: HashMap<String, Value>,
}

struct Loader {
    modules: Vec<Module>,
    by_name: HashMap<String, usize>,
    scopes: HashMap<usize, Scope>,
}

impl Loader {
    fn named(&self, from: usize, name: &str) -> R<usize> {
        self.by_name.get(name).copied().ok_or_else(|| {
            err(format!(
                "{}: imports {name}, which no module is",
                self.modules[from].path
            ))
        })
    }

    /// The modules `roots` apply, with what they import: by layer, each
    /// module's imports before it, then as listed.
    fn linearize(&self, roots: &[usize]) -> R<Vec<usize>> {
        let mut out = Vec::new();
        let mut path = Vec::new();
        for &root in roots {
            self.visit(root, &mut path, &mut out)?;
        }
        out.sort_by_key(|&m| self.modules[m].rank);
        let mut own = None;
        for &m in &out {
            match (self.modules[m].applies == Applies::All, own) {
                (false, None) => own = Some(m),
                (true, Some(own)) => {
                    return Err(err(format!(
                        "{} applies to every tree, so its layer comes before {}'s",
                        self.modules[m].name, self.modules[own].name
                    )));
                }
                _ => {}
            }
        }
        Ok(out)
    }

    fn visit(&self, m: usize, path: &mut Vec<usize>, out: &mut Vec<usize>) -> R<()> {
        if out.contains(&m) {
            return Ok(());
        }
        if let Some(at) = path.iter().position(|&p| p == m) {
            let cycle: Vec<&str> = path[at..]
                .iter()
                .chain([&m])
                .map(|&p| self.modules[p].name.as_str())
                .collect();
            return Err(err(format!("imports cycle: {}", cycle.join(" -> "))));
        }
        path.push(m);
        for name in &self.modules[m].imports {
            let import = self.named(m, name)?;
            if self.modules[import].rank > self.modules[m].rank {
                return Err(err(format!(
                    "{} (layer {}) imports {name} of the later layer {}",
                    self.modules[m].name, self.modules[m].layer, self.modules[import].layer
                )));
            }
            self.visit(import, path, out)?;
        }
        path.pop();
        out.push(m);
        Ok(())
    }

    fn scope(&mut self, m: usize) -> R<Scope> {
        if let Some(scope) = self.scopes.get(&m) {
            return Ok(scope.clone());
        }
        let mut scope = Scope::default();
        let mut shapes = BTreeMap::new();
        for name in self.modules[m].imports.clone() {
            let from = self.scope(self.named(m, &name)?)?;
            scope.data.extend(from.data);
            shapes.extend(from.shapes.as_ref().clone());
            scope.fragments.extend(from.fragments);
        }
        let module = &self.modules[m];
        let path = &module.path;
        for (k, raw) in &module.data {
            let spec = data_spec(datum(raw)?.0, &module.data, &scope.data, 0)
                .map_err(|e| err(format!("{path}: data {k}: {}", e.0)))?;
            scope.data.insert(k.clone(), spec);
        }
        for (head, body) in &module.shapes {
            let at = |e: LoadError| err(format!("{path}: shape {head}: {}", e.0));
            let (shape, params) = syntax::head(head).map_err(at)?;
            let Value::String(body) = body else {
                return Err(err(format!("{path}: shape {shape} is a template string")));
            };
            let template = syntax::template_of(body).map_err(at)?;
            shapes.insert(
                shape,
                Shape {
                    params,
                    body: template,
                    src: body.clone(),
                },
            );
        }
        scope.shapes = Arc::new(shapes);
        scope
            .fragments
            .extend(module.fragments.iter().map(|(k, v)| (k.clone(), v.clone())));
        self.scopes.insert(m, scope.clone());
        Ok(scope)
    }

    /// The rule set of `order`: the data and stages of all its modules, and
    /// the definitions of those not in `shared`. The family joins its
    /// members, so there a repeated stage replaces nothing and a member's
    /// redefinition of a shared definition is left out.
    fn compose(&mut self, order: &[usize], shared: &[usize], family: bool) -> R<Set> {
        let mut set = Set::default();
        let mut data_from: HashMap<String, usize> = HashMap::new();
        let mut def_from: HashMap<String, usize> = HashMap::new();
        let mut shapes: BTreeMap<String, Shape> = BTreeMap::new();
        for &m in order {
            let scope = self.scope(m)?;
            let is_shared = shared.contains(&m);
            let module = &self.modules[m];
            for (name, shape) in scope.shapes.iter() {
                if shapes.get(name).is_some_and(|old| old.src != shape.src) {
                    return Err(err(format!("shape %{name} is defined twice")));
                }
                shapes.insert(name.clone(), shape.clone());
            }
            for (k, raw) in &module.data {
                let extend = datum(raw)?.1;
                if let Some(&other) = data_from.get(k).filter(|_| !family) {
                    let prior = &self.modules[other];
                    if prior.rank == module.rank && !extend {
                        return Err(err(format!(
                            "data {k}: {} and {} set it in one layer",
                            prior.name, module.name
                        )));
                    }
                }
                data_from.insert(k.clone(), m);
                match (extend, set.data.get_mut(k), scope.data[k].clone()) {
                    (true, Some(DataSpec::List(items)), DataSpec::List(more)) => items.extend(more),
                    (true, Some(_), _) => {
                        return Err(err(format!(
                            "{}: data {k}: extend joins two lists",
                            module.path
                        )));
                    }
                    (_, _, value) => {
                        set.data.insert(k.clone(), value);
                    }
                }
            }
            for (name, rows) in &module.rows {
                if set.rows.insert(name.clone(), rows.clone()).is_some() {
                    return Err(err(format!("rows {name} is defined twice")));
                }
            }
            for (head, body) in &module.defines {
                let def = define(module, head, body)?;
                match def_from.get(&def.name).copied() {
                    Some(other) if family && shared.contains(&other) => continue,
                    Some(_) if family => {
                        return Err(err(format!(
                            "{}: define {}: another family member defines it too",
                            def.origin, def.name
                        )));
                    }
                    Some(other) if !def.replaces && !calls_super(&def.body) => {
                        return Err(err(format!(
                            "{}: define {}: {} defines it already; say `override {}` to replace it",
                            module.path, def.name, self.modules[other].name, def.name
                        )));
                    }
                    None if def.replaces => {
                        return Err(err(format!(
                            "{}: define {}: overrides no definition",
                            module.path, def.name
                        )));
                    }
                    _ => {}
                }
                def_from.insert(def.name.clone(), m);
                if !is_shared {
                    set.defs.push(def);
                }
            }
            for (phase, section) in &module.stages {
                let stages = sections(module, &scope, phase, section.clone())?;
                let list = set.phases.entry(phase.clone()).or_default();
                place(
                    list,
                    stages,
                    &scope.shapes,
                    is_shared,
                    phase,
                    module,
                    family,
                )?;
            }
        }
        Ok(set)
    }
}

/// Places a module's stages in its phase: where `before` or `after` says,
/// else after the module's previous stage, else last. A stage of a name
/// already placed replaces it only when it says `override: true`.
fn place(
    list: &mut Vec<Placed>,
    stages: Vec<Stage>,
    shapes: &Arc<BTreeMap<String, Shape>>,
    shared: bool,
    phase: &str,
    module: &Module,
    family: bool,
) -> R<()> {
    let mut previous: Option<usize> = None;
    for stage in stages {
        let name = stage.section.name.clone();
        let fail = |why: String| err(format!("{}: {phase}: stage {name}: {why}", module.path));
        let existing = list.iter().position(|p| p.section.name == name);
        match existing {
            Some(at) if !family && !stage.replaces => {
                let other = &list[at].section.module;
                return Err(fail(match stage.section.rules {
                    Rules::Group(_) => format!("{other} has a group of this name"),
                    Rules::Rewrites(_) => {
                        format!("{other} has it already; say `override: true` to replace it")
                    }
                }));
            }
            None if stage.replaces => return Err(fail("overrides no stage".into())),
            _ => {}
        }
        let mut at = list.len();
        if let Some(old) = existing.filter(|_| stage.replaces) {
            list.remove(old);
            at = old;
            previous = previous.map(|p| if p > old { p - 1 } else { p });
        }
        let find = |target: &str| {
            list.iter()
                .position(|p| p.section.name == target)
                .ok_or_else(|| fail(format!("names {target}, which no earlier stage is")))
        };
        at = match (&stage.before, &stage.after) {
            (Some(_), Some(_)) => return Err(fail("says both before and after".into())),
            (Some(target), None) => find(target)?,
            (None, Some(target)) => find(target)? + 1,
            (None, None) if stage.replaces => at,
            (None, None) => previous.map_or(list.len(), |p| p + 1),
        };
        list.insert(
            at,
            Placed {
                section: stage.section,
                shapes: shapes.clone(),
                shared,
            },
        );
        previous = Some(at);
    }
    Ok(())
}

/// A data entry's value, and whether a list joins the earlier one instead
/// of replacing it: `{ extend: true, items: [...] }`.
fn datum(v: &Value) -> R<(&Value, bool)> {
    match v {
        Value::Object(map) => {
            let items = map
                .get("items")
                .ok_or_else(|| err("an extended list gives its items"))?;
            Ok((items, matches!(map.get("extend"), Some(Value::Bool(true)))))
        }
        _ => Ok((v, false)),
    }
}

/// `[override ]name(params): expression` or a map of cases.
fn define(module: &Module, head: &str, body: &Value) -> R<Def> {
    let at = |e: LoadError| err(format!("{}: define {head}: {}", module.path, e.0));
    let (replaces, written) = match head.strip_prefix("override ") {
        Some(rest) => (true, rest),
        None => (false, head),
    };
    let (name, params) = syntax::head(written).map_err(at)?;
    let body = match body {
        Value::String(expr) => DefBody::Expr(syntax::expression(expr).map_err(at)?),
        Value::Object(cases) => DefBody::Cases(
            cases
                .iter()
                .map(|(rule, value)| match value {
                    Value::String(value) => Ok((
                        syntax::rule(rule).map_err(at)?,
                        syntax::expression(value).map_err(at)?,
                    )),
                    _ => Err(at(err("a case is pattern: expression"))),
                })
                .collect::<R<_>>()?,
        ),
        _ => return Err(at(err("expected an expression or a map of cases"))),
    };
    Ok(Def {
        name,
        params,
        body,
        origin: module.origin(),
        replaces,
    })
}

fn calls_super(body: &DefBody) -> bool {
    fn expr(e: &Expr) -> bool {
        match e {
            Expr::Call(call) => {
                (call.module.is_none() && call.name == "super")
                    || call.piped.as_deref().is_some_and(expr)
                    || call.args.iter().any(|a| match a {
                        Arg::Expr(e) | Arg::Lambda(_, e) | Arg::Named(_, e) => expr(e),
                        Arg::Index(i) => i.key.as_ref().is_some_and(expr),
                    })
            }
            Expr::Or(a, b) => expr(a) || expr(b),
            _ => false,
        }
    }
    match body {
        DefBody::Expr(line) => expr(&line.expr),
        DefBody::Cases(cases) => cases
            .iter()
            .any(|(rule, line)| expr(&line.expr) || rule.when.as_ref().is_some_and(expr)),
    }
}

/// A phase's section: a list of stages, a map from group name to rules,
/// or a plain list of rewrites.
fn sections(module: &Module, scope: &Scope, phase: &str, section: Value) -> R<Vec<Stage>> {
    let at = format!("{}: {phase}", module.origin());
    let plain = |name: String, rules: Rules| Stage {
        section: Section {
            name,
            module: module.name.clone(),
            repeat: false,
            mounted: false,
            rules,
        },
        before: None,
        after: None,
        replaces: false,
    };
    match section {
        Value::Object(groups) => groups
            .into_iter()
            .map(|(group, pairs)| {
                let rules = Rules::Group(pairs_of(&at, scope, pairs, 0, group_value)?);
                Ok(plain(group, rules))
            })
            .collect(),
        Value::Array(items) if items.iter().any(is_stage) => {
            let mut stages = Vec::new();
            for item in items {
                stage(&at, module, scope, item, &mut stages, 0)?;
            }
            Ok(stages)
        }
        Value::Array(_) => {
            let rules = Rules::Rewrites(pairs_of(&at, scope, section, 0, rewrite)?);
            Ok(vec![plain(phase.to_owned(), rules)])
        }
        Value::Null => Ok(Vec::new()),
        _ => Err(err(format!("{at}: expected stages, groups or rewrites"))),
    }
}

fn fragment<'s>(at: &str, scope: &'s Scope, used: &str, depth: usize) -> R<&'s Value> {
    if depth > 16 {
        return Err(err(format!("{at}: use is nested too deep")));
    }
    scope
        .fragments
        .get(used)
        .ok_or_else(|| err(format!("{at}: unknown fragment {used}")))
}

fn stage(
    at: &str,
    module: &Module,
    scope: &Scope,
    item: Value,
    out: &mut Vec<Stage>,
    depth: usize,
) -> R<()> {
    let Value::Object(mut map) = item else {
        return Err(err(format!("{at}: a stage is a mapping")));
    };
    if let Some(Value::String(used)) = map.remove("use") {
        let Value::Array(items) = fragment(at, scope, &used, depth)?.clone() else {
            return Err(err(format!("{at}: fragment {used} is a list")));
        };
        for item in items {
            stage(at, module, scope, item, out, depth + 1)?;
        }
        return Ok(());
    }
    let name = match map.remove("stage") {
        Some(Value::String(name)) => name,
        _ => return Err(err(format!("{at}: a stage has a name: `stage: <name>`"))),
    };
    let mut flag = |key: &str| matches!(map.remove(key), Some(Value::Bool(true)));
    let (repeat, mounted, replaces) = (flag("repeat"), flag("mounted"), flag("override"));
    let mut target = |key: &str| match map.remove(key) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(err(format!("{at}: stage {name}: {key} names a stage"))),
    };
    let (before, after) = (target("before")?, target("after")?);
    let pairs = map.remove("rewrite").unwrap_or(Value::Array(Vec::new()));
    if let Some(key) = map.keys().next() {
        return Err(err(format!("{at}: stage {name}: unknown key {key}")));
    }
    let rules = pairs_of(&format!("{at}: stage {name}"), scope, pairs, depth, rewrite)?;
    out.push(Stage {
        section: Section {
            name,
            module: module.name.clone(),
            repeat,
            mounted,
            rules: Rules::Rewrites(rules),
        },
        before,
        after,
        replaces,
    });
    Ok(())
}

fn pairs_of<V>(
    at: &str,
    scope: &Scope,
    list: Value,
    depth: usize,
    value: fn(Value) -> R<V>,
) -> R<Vec<Pair<V>>> {
    let Value::Array(items) = list else {
        return Err(err(format!(
            "{at}: expected a list of pattern: value pairs"
        )));
    };
    let mut out = Vec::new();
    for item in items {
        let Value::Object(map) = item else {
            return Err(err(format!("{at}: each entry is pattern: value")));
        };
        if map.len() != 1 {
            return Err(err(format!(
                "{at}: each entry holds one pattern: value pair"
            )));
        }
        let (key, v) = map.into_iter().next().expect("one entry");
        if key == "use" {
            let Value::String(used) = v else {
                return Err(err(format!("{at}: use names a fragment")));
            };
            let pairs = fragment(at, scope, &used, depth)?.clone();
            out.extend(pairs_of(at, scope, pairs, depth + 1, value)?);
            continue;
        }
        let fail = |e: LoadError| err(format!("{at}: {key:?}: {}", e.0));
        let text = match &v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        out.push(Pair {
            rule: syntax::rule(&key).map_err(fail)?,
            value: value(v).map_err(fail)?,
            origin: at.to_owned(),
            text,
        });
    }
    Ok(out)
}

fn is_stage(v: &Value) -> bool {
    matches!(v, Value::Object(m) if m.contains_key("stage"))
}

fn rewrite(value: Value) -> R<Rewrite> {
    match value {
        Value::String(value) => syntax::rewrite(&value),
        _ => Err(err("a rewrite is pattern: template")),
    }
}

/// A group rule's value by its shape: a map from edge kinds to targets, or
/// expressions.
fn group_value(value: Value) -> R<GroupValue> {
    match value {
        Value::Object(map) => {
            let mut edges = Vec::new();
            for (kind, spec) in map {
                match spec {
                    Value::Array(items) => {
                        for item in items {
                            edges.push(edge(&kind, item)?);
                        }
                    }
                    one => edges.push(edge(&kind, one)?),
                }
            }
            Ok(GroupValue::Edges(edges))
        }
        value => {
            let mut exprs = Vec::new();
            expressions(value, &mut exprs)?;
            Ok(GroupValue::Exprs(exprs))
        }
    }
}

fn expressions(value: Value, out: &mut Vec<Line>) -> R<()> {
    match value {
        Value::String(src) => out.push(syntax::expression(&src)?),
        Value::Array(items) => {
            for item in items {
                expressions(item, out)?;
            }
        }
        _ => return Err(err("a value is an expression or a list of them")),
    }
    Ok(())
}

/// An edge: its target, or a map of to, from and attributes.
fn edge(kind: &str, value: Value) -> R<Edge> {
    let text = |v: Value| match v {
        Value::String(s) => syntax::expression(&s),
        _ => Err(err("an edge field is an expression")),
    };
    let (mut to, mut from, mut attributes) = (None, None, Vec::new());
    match value {
        Value::String(_) => to = Some(text(value)?),
        Value::Object(map) => {
            for (key, v) in map {
                match key.as_str() {
                    "to" => to = Some(text(v)?),
                    "from" => from = Some(text(v)?),
                    _ => attributes.push((key, text(v)?)),
                }
            }
        }
        _ => {
            return Err(err(
                "an edge is an expression or a map of to, from and attributes",
            ));
        }
    }
    Ok(Edge {
        kind: kind.to_owned(),
        to: to.ok_or_else(|| err("an edge needs to:"))?,
        from,
        attributes,
    })
}

/// A data value, with each `%name` item replaced by that data's value: the
/// same module's first, then what it imports. A list reference splices in.
fn data_spec(
    v: &Value,
    raw: &Map<String, Value>,
    used: &BTreeMap<String, DataSpec>,
    depth: usize,
) -> R<DataSpec> {
    if depth > 16 {
        return Err(err("data references are nested too deep"));
    }
    Ok(match v {
        Value::Bool(b) => DataSpec::Bool(*b),
        Value::Number(n) => DataSpec::Num(
            n.as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| err("a number is a u32"))?,
        ),
        Value::String(s) => match s.strip_prefix('%') {
            Some(r) => match raw.get(r) {
                Some(v) => data_spec(datum(v)?.0, raw, used, depth + 1)?,
                None => used
                    .get(r)
                    .cloned()
                    .ok_or_else(|| err(format!("unknown data %{r}")))?,
            },
            None => DataSpec::Str(s.clone()),
        },
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match (
                    item.as_str().is_some_and(|s| s.starts_with('%')),
                    data_spec(item, raw, used, depth)?,
                ) {
                    (true, DataSpec::List(spliced)) => out.extend(spliced),
                    (_, one) => out.push(one),
                }
            }
            DataSpec::List(out)
        }
        _ => return Err(err("data is a bool, number, string or list")),
    })
}
