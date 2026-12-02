use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::base::error::Error;
use crate::syntax::parse::{self, Rule, parse};
use crate::syntax::{
    Cache, DataSpec, Def, DefBody, Edge, Pair, Parsed, Pipeline, Placed, Program, Rules, Section,
    Set, Shape, Value as GroupValue,
};

type R<T> = Result<T, Error>;

fn from_yaml<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, serde_saphyr::Error> {
    serde_saphyr::from_str_with_options(text, serde_saphyr::options! { strict_booleans: true })
}

pub(crate) struct Read {
    pipeline: Pipeline,
    loader: Loader,
}

pub(crate) fn read(pipeline: &str, modules: &[(&str, &str)]) -> R<Read> {
    let pipeline: Pipeline = from_yaml(pipeline)?;
    let modules = modules
        .iter()
        .map(|(path, yaml)| Module::read(&pipeline.layers, path, yaml))
        .collect::<R<Vec<_>>>()?;
    let mut by_name = HashMap::new();
    for (at, m) in modules.iter().enumerate() {
        if let Some(other) = by_name.insert(m.name.clone(), at) {
            return Err(Error::new(
                "duplicate_module",
                format!(
                    "{} and {}: two modules named {}",
                    modules[other].path, m.path, m.name
                ),
            ));
        }
    }
    for m in &modules {
        if let Some(phase) = m
            .stages
            .keys()
            .find(|k| !pipeline.phases.iter().any(|p| p.name == **k))
        {
            return Err(Error::new(
                "unknown_phase",
                format!("{}: stages: no phase {phase}", m.path),
            ));
        }
    }
    let loader = Loader {
        modules,
        by_name,
        scopes: HashMap::new(),
    };
    Ok(Read { pipeline, loader })
}

pub(crate) fn compose(read: Read, scopes: &[(Option<&str>, bool)]) -> R<(Program, Vec<usize>)> {
    let Read {
        pipeline,
        mut loader,
    } = read;
    let walking = |per_input: bool| -> Vec<&str> {
        let sets: Vec<&String> = pipeline
            .tree_sets
            .iter()
            .filter(|(_, kind)| (kind.as_str() == "per_input") == per_input)
            .map(|(name, _)| name)
            .collect();
        pipeline
            .phases
            .iter()
            .filter(|p| p.walks.iter().any(|w| sets.contains(&w)))
            .map(|p| p.name.as_str())
            .collect()
    };
    let (inputs, whole) = (walking(true), walking(false));
    let all: Vec<&str> = pipeline.phases.iter().map(|p| p.name.as_str()).collect();
    let shared_order = loader.linearize(&loader.roots(|a| *a == Applies::All))?;
    let shared = loader.compose(&shared_order, &[], &all)?;
    let (mut orders, mut sets, mut of_source) = (Vec::new(), Vec::new(), Vec::new());
    for (scope, _) in scopes {
        let order = loader.linearize(&loader.roots(|a| a.selects(*scope)))?;
        let at = match orders.iter().position(|o| *o == order) {
            Some(at) => at,
            None => {
                sets.push(loader.compose(&order, &shared_order, &inputs)?);
                orders.push(order);
                orders.len() - 1
            }
        };
        of_source.push(at);
    }
    let read: Vec<Option<&str>> = scopes
        .iter()
        .filter(|(_, reads)| *reads)
        .map(|(scope, _)| *scope)
        .collect();
    let order = loader.linearize(&loader.roots(|a| read.iter().any(|l| a.selects(*l))))?;
    sets.push(loader.compose(&order, &shared_order, &whole)?);
    Ok((
        Program {
            pipeline,
            shared,
            sets,
        },
        of_source,
    ))
}

#[derive(PartialEq)]
enum Applies {
    All,
    Scopes(Vec<String>),
    Imported,
}

impl Applies {
    fn selects(&self, scope: Option<&str>) -> bool {
        match self {
            Applies::All => true,
            Applies::Scopes(names) => scope.is_some_and(|l| names.iter().any(|n| n == l)),
            Applies::Imported => false,
        }
    }
}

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
        let at = |code: &'static str, what: String| Error::new(code, format!("{path}: {what}"));
        let mut top =
            match from_yaml::<Value>(yaml).map_err(|e| at("yaml", format!("yaml: {e}")))? {
                Value::Object(top) => top,
                _ => return Err(at("module_not_mapping", "expected a mapping".into())),
            };
        let mut head = match top.remove("module") {
            Some(Value::Object(head)) => head,
            _ => {
                return Err(at(
                    "bad_module_head",
                    "module: expected name, layer, applies and imports".into(),
                ));
            }
        };
        let mut name = |key: &str| match head.remove(key) {
            Some(Value::String(s)) => Ok(s),
            _ => Err(at(
                "bad_module_name",
                format!("module: {key}: expected a name"),
            )),
        };
        let (name, layer) = (name("name")?, name("layer")?);
        let rank = layers.iter().position(|l| *l == layer).ok_or_else(|| {
            at(
                "unknown_layer",
                format!("layer {layer} is not in pipeline.yaml layers"),
            )
        })?;
        let applies = match head.remove("applies") {
            None => Applies::Imported,
            Some(Value::String(s)) if s == "all" => Applies::All,
            Some(Value::Object(mut map)) => {
                let scopes = match map.remove("scope") {
                    Some(Value::String(s)) => vec![s],
                    Some(list @ Value::Array(_)) => serde_json::from_value(list).map_err(|_| {
                        at("bad_applies", "applies: scope is a name or a list".into())
                    })?,
                    _ => return Err(at("bad_applies", "applies: expected scope".into())),
                };
                if let Some(key) = map.keys().next() {
                    return Err(at("unknown_key", format!("applies: unknown key {key}")));
                }
                Applies::Scopes(scopes)
            }
            Some(_) => return Err(at("bad_applies", "applies is all or { scope: ... }".into())),
        };
        let imports = match head.remove("imports") {
            None => Vec::new(),
            Some(list) => serde_json::from_value(list)
                .map_err(|_| at("bad_imports", "imports is a list of module names".into()))?,
        };
        head.remove("files");
        if let Some(key) = head.keys().next() {
            return Err(at("unknown_key", format!("module: unknown key {key}")));
        }
        let mut mapping = |key: &str| match top.remove(key) {
            None => Ok(Map::new()),
            Some(Value::Object(map)) => Ok(map),
            Some(_) => Err(at("section_not_mapping", format!("{key} is a mapping"))),
        };
        let data = mapping("data")?;
        let shapes = mapping("shapes")?;
        let fragments = mapping("fragments")?;
        let defines = mapping("define")?;
        let stages = mapping("stages")?;
        let rows = match top.remove("rows") {
            None => BTreeMap::new(),
            Some(rows) => {
                serde_json::from_value(rows).map_err(|e| at("bad_rows", format!("rows: {e}")))?
            }
        };
        if let Some(key) = top.keys().next() {
            return Err(at("unknown_key", format!("unknown key {key}")));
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
    fn roots(&self, select: impl Fn(&Applies) -> bool) -> Vec<usize> {
        (0..self.modules.len())
            .filter(|&at| select(&self.modules[at].applies))
            .collect()
    }

    fn named(&self, from: usize, name: &str) -> R<usize> {
        self.by_name.get(name).copied().ok_or_else(|| {
            Error::new(
                "unknown_import",
                format!(
                    "{}: imports {name}, which no module is",
                    self.modules[from].path
                ),
            )
        })
    }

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
                    return Err(Error::new(
                        "layer_order",
                        format!(
                            "{} applies to every tree, so its layer comes before {}'s",
                            self.modules[m].name, self.modules[own].name
                        ),
                    ));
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
            return Err(Error::new(
                "import_cycle",
                format!("imports cycle: {}", cycle.join(" -> ")),
            ));
        }
        path.push(m);
        for name in &self.modules[m].imports {
            let import = self.named(m, name)?;
            if self.modules[import].rank > self.modules[m].rank {
                return Err(Error::new(
                    "import_later_layer",
                    format!(
                        "{} (layer {}) imports {name} of the later layer {}",
                        self.modules[m].name, self.modules[m].layer, self.modules[import].layer
                    ),
                ));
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
                .map_err(|e| e.context(format!("{path}: data {k}")))?;
            scope.data.insert(k.clone(), spec);
        }
        for (head, body) in &module.shapes {
            let at = |e: Error| e.context(format!("{path}: shape {head}"));
            let (shape, params) = signature(head).map_err(at)?;
            let Value::String(body) = body else {
                return Err(Error::new(
                    "shape_not_template",
                    format!("{path}: shape {shape} is a template string"),
                ));
            };
            let body = parse(Rule::template, "template", body).map_err(at)?;
            shapes.insert(shape, Shape { params, body });
        }
        scope.shapes = Arc::new(shapes);
        scope
            .fragments
            .extend(module.fragments.iter().map(|(k, v)| (k.clone(), v.clone())));
        self.scopes.insert(m, scope.clone());
        Ok(scope)
    }

    fn compose(&mut self, order: &[usize], shared: &[usize], phases: &[&str]) -> R<Set> {
        let mut set = Set::default();
        let mut data_from: HashMap<String, usize> = HashMap::new();
        let mut def_from: HashMap<String, usize> = HashMap::new();
        let mut shapes: BTreeMap<String, Shape> = BTreeMap::new();
        for &m in order {
            let scope = self.scope(m)?;
            let is_shared = shared.contains(&m);
            let module = &self.modules[m];
            for (name, shape) in scope.shapes.iter() {
                if shapes
                    .get(name)
                    .is_some_and(|old| old.body.src() != shape.body.src())
                {
                    return Err(Error::new(
                        "duplicate_shape",
                        format!("shape %{name} is defined twice"),
                    ));
                }
                shapes.insert(name.clone(), shape.clone());
            }
            for (k, raw) in &module.data {
                let extend = datum(raw)?.1;
                if let Some(&other) = data_from.get(k) {
                    let prior = &self.modules[other];
                    if prior.rank == module.rank && !extend {
                        return Err(Error::new(
                            "data_set_twice",
                            format!(
                                "data {k}: {} and {} set it in one layer",
                                prior.name, module.name
                            ),
                        ));
                    }
                }
                data_from.insert(k.clone(), m);
                match (extend, set.data.get_mut(k), scope.data[k].clone()) {
                    (true, Some(DataSpec::List(items)), DataSpec::List(more)) => {
                        for item in more {
                            if !items.contains(&item) {
                                items.push(item);
                            }
                        }
                    }
                    (true, Some(_), _) => {
                        return Err(Error::new(
                            "extend_joins_lists",
                            format!("{}: data {k}: extend joins two lists", module.path),
                        ));
                    }
                    (_, _, value) => {
                        set.data.insert(k.clone(), value);
                    }
                }
            }
            for (name, rows) in &module.rows {
                if set.rows.insert(name.clone(), rows.clone()).is_some() {
                    return Err(Error::new(
                        "duplicate_rows",
                        format!("rows {name} is defined twice"),
                    ));
                }
            }
            for (head, body) in &module.defines {
                let def = define(module, head, body)?;
                match def_from.get(&def.name).copied() {
                    Some(other) if !def.replaces && !calls_super(&def.body) => {
                        return Err(Error::new(
                            "define_needs_override",
                            format!(
                                "{}: define {}: {} defines it already; say `override {}` to replace it",
                                module.path, def.name, self.modules[other].name, def.name
                            ),
                        ));
                    }
                    None if def.replaces => {
                        return Err(Error::new(
                            "override_of_nothing",
                            format!(
                                "{}: define {}: overrides no definition",
                                module.path, def.name
                            ),
                        ));
                    }
                    _ => {}
                }
                def_from.insert(def.name.clone(), m);
                if !is_shared {
                    set.defs.push(def);
                }
            }
            for (phase, section) in &module.stages {
                if !phases.contains(&phase.as_str()) {
                    continue;
                }
                let stages = sections(module, &scope, phase, section.clone())?;
                let list = set.phases.entry(phase.clone()).or_default();
                place(list, stages, &scope.shapes, is_shared, phase, module)?;
            }
        }
        Ok(set)
    }
}

fn place(
    list: &mut Vec<Placed>,
    stages: Vec<Stage>,
    shapes: &Arc<BTreeMap<String, Shape>>,
    shared: bool,
    phase: &str,
    module: &Module,
) -> R<()> {
    let mut previous: Option<usize> = None;
    for stage in stages {
        let name = stage.section.name.clone();
        let fail = |code: &'static str, why: String| {
            Error::new(
                code,
                format!("{}: {phase}: stage {name}: {why}", module.path),
            )
        };
        let existing = list.iter().position(|p| p.section.name == name);
        match existing {
            Some(at) if !stage.replaces => {
                let other = &list[at].section.module;
                return Err(match stage.section.rules {
                    Rules::Group(_) => fail(
                        "duplicate_group",
                        format!("{other} has a group of this name"),
                    ),
                    Rules::Rewrites(_) => fail(
                        "stage_needs_override",
                        format!("{other} has it already; say `override: true` to replace it"),
                    ),
                });
            }
            None if stage.replaces => {
                return Err(fail("override_of_nothing", "overrides no stage".into()));
            }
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
                .ok_or_else(|| {
                    fail(
                        "unknown_stage_anchor",
                        format!("names {target}, which no earlier stage is"),
                    )
                })
        };
        at = match (&stage.before, &stage.after) {
            (Some(_), Some(_)) => {
                return Err(fail(
                    "stage_before_and_after",
                    "says both before and after".into(),
                ));
            }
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

fn datum(v: &Value) -> R<(&Value, bool)> {
    match v {
        Value::Object(map) => {
            let items = map.get("items").ok_or_else(|| {
                Error::new("extend_needs_items", "an extended list gives its items")
            })?;
            Ok((items, matches!(map.get("extend"), Some(Value::Bool(true)))))
        }
        _ => Ok((v, false)),
    }
}

fn define(module: &Module, head: &str, body: &Value) -> R<Def> {
    let at = |e: Error| e.context(format!("{}: define {head}", module.path));
    let (replaces, written) = match head.strip_prefix("override ") {
        Some(rest) => (true, rest),
        None => (false, head),
    };
    let (name, params) = signature(written).map_err(at)?;
    let (body, cache) = match body {
        Value::Object(map) if map.contains_key("body") => {
            let unknown = map
                .keys()
                .find(|k| !matches!(k.as_str(), "body" | "cache" | "keep"));
            if let Some(key) = unknown {
                return Err(at(Error::new("unknown_key", format!("unknown key {key}"))));
            }
            match map.get("keep") {
                None => {}
                Some(Value::String(keep)) if keep == "tree" => {}
                Some(other) => {
                    return Err(at(Error::new(
                        "bad_keep",
                        format!("keep: {other} is not tree"),
                    )));
                }
            }
            let cache = map.get("cache").map(cache).transpose().map_err(at)?;
            (&map["body"], cache.unwrap_or_default())
        }
        _ => (body, Cache::default()),
    };
    let body = match body {
        Value::String(expr) => DefBody::Expr(expression(expr).map_err(at)?),
        Value::Object(cases) => DefBody::Cases(
            cases
                .iter()
                .map(|(rule, value)| match value {
                    Value::String(value) => {
                        Ok((line(rule).map_err(at)?, expression(value).map_err(at)?))
                    }
                    _ => Err(at(Error::new("bad_case", "a case is pattern: expression"))),
                })
                .collect::<R<_>>()?,
        ),
        _ => {
            return Err(at(Error::new(
                "bad_define",
                "expected an expression or a map of cases",
            )));
        }
    };
    Ok(Def {
        name,
        params,
        body,
        origin: module.origin(),
        replaces,
        cache,
    })
}

fn cache(v: &Value) -> R<Cache> {
    let bound = |s: &str| {
        s.strip_prefix("lru(")?
            .strip_suffix(')')?
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|&n| n > 0)
    };
    match v {
        Value::String(s) if s == "off" => Ok(Cache::Off),
        Value::String(s) if s == "on" => Ok(Cache::On),
        Value::Bool(false) => Ok(Cache::Off),
        Value::Bool(true) => Ok(Cache::On),
        Value::String(s) => bound(s)
            .map(Cache::Lru)
            .ok_or_else(|| Error::new("bad_cache", format!("cache: {s} is not off, on or lru(n)"))),
        other => Err(Error::new(
            "bad_cache",
            format!("cache: {other} is not off, on or lru(n)"),
        )),
    }
}

fn signature(src: &str) -> R<(String, Vec<String>)> {
    let parsed = parse(Rule::head, "head", src)?;
    let mut parts = parsed.root().children();
    let name = parse::text(parts.next().expect("a head names its definition")).to_owned();
    let params = parts
        .map(|p| parse::text(parse::first(p)).to_owned())
        .collect();
    Ok((name, params))
}

fn line(src: &str) -> R<Parsed> {
    parse(Rule::line, "rule", src.trim())
}

fn expression(src: &str) -> R<Parsed> {
    parse(Rule::value, "expression", src)
}

fn calls_super(body: &DefBody) -> bool {
    let calls = |p: &Parsed| {
        p.root().descendants().any(|n| {
            parse::rule(n) == Rule::call && {
                let path = parse::first(n);
                parse::rule(path) == Rule::name && parse::text(path) == "super"
            }
        })
    };
    match body {
        DefBody::Expr(value) => calls(value),
        DefBody::Cases(cases) => cases
            .iter()
            .any(|(rule, value)| calls(value) || calls(rule)),
    }
}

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
        _ => Err(Error::new(
            "bad_section",
            format!("{at}: expected stages, groups or rewrites"),
        )),
    }
}

fn fragment<'s>(at: &str, scope: &'s Scope, used: &str, depth: usize) -> R<&'s Value> {
    if depth > 16 {
        return Err(Error::new(
            "use_too_deep",
            format!("{at}: use is nested too deep"),
        ));
    }
    scope
        .fragments
        .get(used)
        .ok_or_else(|| Error::new("unknown_fragment", format!("{at}: unknown fragment {used}")))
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
        return Err(Error::new(
            "stage_not_mapping",
            format!("{at}: a stage is a mapping"),
        ));
    };
    if let Some(Value::String(used)) = map.remove("use") {
        let Value::Array(items) = fragment(at, scope, &used, depth)?.clone() else {
            return Err(Error::new(
                "fragment_is_list",
                format!("{at}: fragment {used} is a list"),
            ));
        };
        for item in items {
            stage(at, module, scope, item, out, depth + 1)?;
        }
        return Ok(());
    }
    let name = match map.remove("stage") {
        Some(Value::String(name)) => name,
        _ => {
            return Err(Error::new(
                "stage_needs_name",
                format!("{at}: a stage has a name: `stage: <name>`"),
            ));
        }
    };
    let mut flag = |key: &str| matches!(map.remove(key), Some(Value::Bool(true)));
    let (repeat, mounted, replaces) = (flag("repeat"), flag("mounted"), flag("override"));
    let mut target = |key: &str| match map.remove(key) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(Error::new(
            "bad_stage_ref",
            format!("{at}: stage {name}: {key} names a stage"),
        )),
    };
    let (before, after) = (target("before")?, target("after")?);
    let pairs = map.remove("rewrite").unwrap_or(Value::Array(Vec::new()));
    if let Some(key) = map.keys().next() {
        return Err(Error::new(
            "unknown_key",
            format!("{at}: stage {name}: unknown key {key}"),
        ));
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
        return Err(Error::new(
            "expected_pairs",
            format!("{at}: expected a list of pattern: value pairs"),
        ));
    };
    let mut out = Vec::new();
    for item in items {
        let Value::Object(map) = item else {
            return Err(Error::new(
                "bad_pair",
                format!("{at}: each entry is pattern: value"),
            ));
        };
        if map.len() != 1 {
            return Err(Error::new(
                "bad_pair",
                format!("{at}: each entry holds one pattern: value pair"),
            ));
        }
        let (key, v) = map.into_iter().next().expect("one entry");
        if key == "use" {
            let Value::String(used) = v else {
                return Err(Error::new(
                    "use_names_fragment",
                    format!("{at}: use names a fragment"),
                ));
            };
            let pairs = fragment(at, scope, &used, depth)?.clone();
            out.extend(pairs_of(at, scope, pairs, depth + 1, value)?);
            continue;
        }
        let fail = |e: Error| e.context(format!("{at}: {key:?}"));
        let text = match &v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        out.push(Pair {
            rule: line(&key).map_err(fail)?,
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

fn rewrite(value: Value) -> R<Parsed> {
    match value {
        Value::String(value) => parse(Rule::rewrite, "rewrite", &value),
        _ => Err(Error::new("bad_rewrite", "a rewrite is pattern: template")),
    }
}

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

fn expressions(value: Value, out: &mut Vec<Parsed>) -> R<()> {
    match value {
        Value::String(src) => out.push(expression(&src)?),
        Value::Array(items) => {
            for item in items {
                expressions(item, out)?;
            }
        }
        _ => {
            return Err(Error::new(
                "bad_value",
                "a value is an expression or a list of them",
            ));
        }
    }
    Ok(())
}

fn edge(kind: &str, value: Value) -> R<Edge> {
    let text = |v: Value| match v {
        Value::String(s) => expression(&s),
        _ => Err(Error::new("bad_edge", "an edge field is an expression")),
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
            return Err(Error::new(
                "bad_edge",
                "an edge is an expression or a map of to, from and attributes",
            ));
        }
    }
    Ok(Edge {
        kind: kind.to_owned(),
        to: to.ok_or_else(|| Error::new("edge_needs_to", "an edge needs to:"))?,
        from,
        attributes,
    })
}

fn data_spec(
    v: &Value,
    raw: &Map<String, Value>,
    used: &BTreeMap<String, DataSpec>,
    depth: usize,
) -> R<DataSpec> {
    if depth > 16 {
        return Err(Error::new(
            "data_too_deep",
            "data references are nested too deep",
        ));
    }
    Ok(match v {
        Value::Bool(b) => DataSpec::Bool(*b),
        Value::Number(n) => DataSpec::Num(
            n.as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| Error::new("bad_number", "a number is a u32"))?,
        ),
        Value::String(s) => match s.strip_prefix('%') {
            Some(r) => match raw.get(r) {
                Some(v) => data_spec(datum(v)?.0, raw, used, depth + 1)?,
                None => used
                    .get(r)
                    .cloned()
                    .ok_or_else(|| Error::new("unknown_data", format!("unknown data %{r}")))?,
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
        _ => {
            return Err(Error::new(
                "bad_data",
                "data is a bool, number, string or list",
            ));
        }
    })
}
