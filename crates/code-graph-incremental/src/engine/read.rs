//! Reads pipeline.yaml and the rule files into a `spec::Program`: imports,
//! `use:` splices and shapes are expanded here, and every string goes
//! through the grammar.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value};

use super::spec::{
    DataSpec, Def, DefBody, Edge, File, Pair, Program, Rewrite, Rules, Section, Template,
    TemplateItem, Value as GroupValue,
};
use super::syntax;
use crate::error::LoadError;

/// The YAML a pipeline compiles from: pipeline.yaml, the rule files every
/// language shares, the libraries rule files import by name, and each
/// language's own rule file, if it has one.
#[derive(Clone, Copy)]
pub struct Sources<'a> {
    pub pipeline: &'a str,
    pub rules: &'a [(&'a str, &'a str)],
    pub libs: &'a [(&'a str, &'a str)],
    pub langs: &'a [Option<&'a str>],
    /// The rule files whose members read files; their union is the family's
    /// rule file, last in `langs`, for trees that span the family.
    pub family: &'a [usize],
}

pub fn program(sources: &Sources) -> Result<Program, LoadError> {
    let pipeline = orbit_utils::yaml::from_str(sources.pipeline)?;
    let mut reader = Reader {
        libs: sources.libs,
        loaded: HashMap::new(),
        loading: Vec::new(),
    };
    let mut shared = File::default();
    for (name, yaml) in sources.rules {
        let file = reader.file(&format!("config/rules/{name}.yaml"), yaml)?;
        merge(&mut shared, file)?;
    }
    let mut langs = sources
        .langs
        .iter()
        .enumerate()
        .map(|(at, yaml)| {
            yaml.map(|yaml| reader.file(&format!("language file {at}"), yaml))
                .transpose()
        })
        .collect::<Result<Vec<Option<File>>, _>>()?;
    let family = family(&shared, &langs, sources.family)?;
    langs.push(Some(family));
    Ok(Program {
        pipeline,
        shared,
        langs,
    })
}

/// The family's rule file: every member's own rules, over the members'
/// data together.
fn family(shared: &File, langs: &[Option<File>], members: &[usize]) -> Result<File, LoadError> {
    let mut family = File::default();
    for file in members.iter().filter_map(|&at| langs[at].as_ref()) {
        let mut data = shared.data.clone();
        data.extend(file.data.clone());
        for (name, value) in &data {
            match family.data.get_mut(name) {
                Some(DataSpec::List(items)) => {
                    if let DataSpec::List(more) = value {
                        for item in more {
                            if !items.contains(item) {
                                items.push(item.clone());
                            }
                        }
                    }
                }
                Some(_) => {}
                None => {
                    family.data.insert(name.clone(), value.clone());
                }
            }
        }
        for d in &file.defs {
            if shared.defs.iter().any(|s| s.name == d.name) {
                continue;
            }
            if family.defs.iter().any(|f| f.name == d.name) {
                return Err(err(format!(
                    "{}: define {}: another family member defines it too",
                    d.origin, d.name
                )));
            }
            family.defs.push(d.clone());
        }
        for (phase, sections) in &file.phases {
            family
                .phases
                .entry(phase.clone())
                .or_default()
                .extend(sections.iter().cloned());
        }
    }
    Ok(family)
}

fn err(msg: impl Into<String>) -> LoadError {
    LoadError(msg.into())
}

fn merge(into: &mut File, from: File) -> Result<(), LoadError> {
    for (k, v) in from.data {
        if into.data.insert(k.clone(), v).is_some() {
            return Err(err(format!("data {k} is defined twice")));
        }
    }
    into.defs.extend(from.defs);
    into.tables.extend(from.tables);
    for (phase, sections) in from.phases {
        into.phases.entry(phase).or_default().extend(sections);
    }
    Ok(())
}

/// What a file brings into scope: its imports' and its own data, shapes and
/// reusable stages.
#[derive(Default, Clone)]
struct Scope {
    data: BTreeMap<String, DataSpec>,
    shapes: HashMap<String, (Vec<String>, Template)>,
    stages: HashMap<String, Value>,
}

struct Reader<'a> {
    libs: &'a [(&'a str, &'a str)],
    loaded: HashMap<String, Scope>,
    loading: Vec<String>,
}

impl Reader<'_> {
    fn top(name: &str, yaml: &str) -> Result<Map<String, Value>, LoadError> {
        match orbit_utils::yaml::from_str::<Value>(yaml)
            .map_err(|e| err(format!("{name}: yaml: {e}")))?
        {
            Value::Object(top) => Ok(top),
            Value::Null => Ok(Map::new()),
            _ => Err(err(format!("{name}: expected a mapping"))),
        }
    }

    fn lib(&mut self, name: &str) -> Result<Scope, LoadError> {
        if let Some(scope) = self.loaded.get(name) {
            return Ok(scope.clone());
        }
        if self.loading.iter().any(|n| n == name) {
            return Err(err(format!("library {name} imports itself")));
        }
        let yaml = self
            .libs
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, y)| *y)
            .ok_or_else(|| err(format!("unknown library {name}")))?;
        self.loading.push(name.to_owned());
        let path = format!("config/lib/{name}.yaml");
        let mut top = Self::top(&path, yaml)?;
        let scope = self.scope(&path, &mut top)?;
        if let Some(key) = top.keys().next() {
            return Err(err(format!(
                "{path}: {key} belongs in a rule or language file"
            )));
        }
        self.loading.pop();
        self.loaded.insert(name.to_owned(), scope.clone());
        Ok(scope)
    }

    fn scope(&mut self, name: &str, top: &mut Map<String, Value>) -> Result<Scope, LoadError> {
        let mut scope = Scope::default();
        if let Some(imports) = top.remove("import") {
            let imports: Vec<String> = serde_json::from_value(imports)
                .map_err(|_| err(format!("{name}: import is a list of library names")))?;
            for lib in imports {
                let from = self.lib(&lib)?;
                scope.data.extend(from.data);
                scope.shapes.extend(from.shapes);
                scope.stages.extend(from.stages);
            }
        }
        if let Some(data) = top.remove("data") {
            let Value::Object(data) = data else {
                return Err(err(format!("{name}: data is a mapping")));
            };
            for k in data.keys() {
                let spec = data_spec(&data[k], &data, &scope.data, 0)
                    .map_err(|e| err(format!("{name}: data {k}: {}", e.0)))?;
                scope.data.insert(k.clone(), spec);
            }
        }
        if let Some(shapes) = top.remove("shapes") {
            let Value::Object(shapes) = shapes else {
                return Err(err(format!("{name}: shapes is a mapping")));
            };
            for (head, body) in shapes {
                let at = |e: LoadError| err(format!("{name}: shape {head}: {}", e.0));
                let (shape, params) = syntax::head(&head).map_err(at)?;
                let Value::String(body) = body else {
                    return Err(err(format!("{name}: shape {shape} is a template string")));
                };
                let body = syntax::template_of(&body).map_err(at)?;
                scope.shapes.insert(shape, (params, body));
            }
        }
        if let Some(stages) = top.remove("stages") {
            let Value::Object(stages) = stages else {
                return Err(err(format!("{name}: stages is a mapping")));
            };
            scope.stages.extend(stages);
        }
        Ok(scope)
    }

    fn file(&mut self, name: &str, yaml: &str) -> Result<File, LoadError> {
        let mut top = Self::top(name, yaml)?;
        let scope = self.scope(name, &mut top)?;
        let mut file = File {
            data: scope.data.clone(),
            ..File::default()
        };
        if let Some(tables) = top.remove("tables") {
            file.tables =
                serde_json::from_value(tables).map_err(|e| err(format!("{name}: tables: {e}")))?;
        }
        if let Some(defs) = top.remove("define") {
            let Value::Object(defs) = defs else {
                return Err(err(format!("{name}: define is a mapping")));
            };
            for (head, body) in defs {
                let at = |e: LoadError| err(format!("{name}: define {head}: {}", e.0));
                let (def, params) = syntax::head(&head).map_err(at)?;
                let body = match body {
                    Value::String(expr) => DefBody::Expr(syntax::expression(&expr).map_err(at)?),
                    Value::Object(cases) => DefBody::Cases(
                        cases
                            .into_iter()
                            .map(|(rule, value)| match value {
                                Value::String(value) => Ok((
                                    syntax::rule(&rule).map_err(at)?,
                                    syntax::expression(&value).map_err(at)?,
                                )),
                                _ => Err(at(err("a case is pattern: expression"))),
                            })
                            .collect::<Result<_, _>>()?,
                    ),
                    _ => return Err(at(err("expected an expression or a map of cases"))),
                };
                file.defs.push(Def {
                    name: def,
                    params,
                    body,
                    origin: name.to_owned(),
                });
            }
        }
        for (phase, section) in top {
            let sections = self.section(name, &scope, &phase, section)?;
            file.phases.insert(phase, sections);
        }
        Ok(file)
    }

    /// A phase section: a list of stages, a map from group name to rules,
    /// or a plain list of rewrites.
    fn section(
        &self,
        name: &str,
        scope: &Scope,
        phase: &str,
        section: Value,
    ) -> Result<Vec<Section>, LoadError> {
        let at = format!("{name}: {phase}");
        match section {
            Value::Object(groups) => groups
                .into_iter()
                .map(|(group, pairs)| {
                    Ok(Section {
                        name: group,
                        repeat: false,
                        before_regions: false,
                        rules: Rules::Group(self.pairs(&at, scope, pairs, 0, group_value)?),
                    })
                })
                .collect(),
            Value::Array(items) if items.iter().any(is_stage) => {
                let mut sections = Vec::new();
                for item in items {
                    self.stage(&at, scope, item, &mut sections, 0)?;
                }
                Ok(sections)
            }
            Value::Array(_) => Ok(vec![Section {
                name: phase.to_owned(),
                repeat: false,
                before_regions: false,
                rules: Rules::Rewrites(self.pairs(&at, scope, section, 0, rewrite)?),
            }]),
            Value::Null => Ok(Vec::new()),
            _ => Err(err(format!("{at}: expected stages, groups or rewrites"))),
        }
    }

    fn stage(
        &self,
        at: &str,
        scope: &Scope,
        item: Value,
        out: &mut Vec<Section>,
        depth: usize,
    ) -> Result<(), LoadError> {
        let Value::Object(mut map) = item else {
            return Err(err(format!("{at}: a stage is a mapping")));
        };
        if let Some(Value::String(used)) = map.remove("use") {
            let stages = scope
                .stages
                .get(&used)
                .ok_or_else(|| err(format!("{at}: unknown stages {used}")))?;
            let Value::Array(items) = stages.clone() else {
                return Err(err(format!("{at}: stages {used} is a list")));
            };
            if depth > 16 {
                return Err(err(format!("{at}: use is nested too deep")));
            }
            for item in items {
                self.stage(at, scope, item, out, depth + 1)?;
            }
            return Ok(());
        }
        let name = match map.remove("stage") {
            Some(Value::String(name)) => name,
            _ => return Err(err(format!("{at}: a stage has a name: `stage: <name>`"))),
        };
        let repeat = matches!(map.remove("repeat"), Some(Value::Bool(true)));
        let before_regions = match map.remove("before") {
            None => false,
            Some(Value::String(s)) if s == "regions" => true,
            Some(other) => {
                return Err(err(format!(
                    "{at}: stage {name}: before is `regions`, not {other}"
                )));
            }
        };
        let pairs = map.remove("rewrite").unwrap_or(Value::Array(Vec::new()));
        if let Some(key) = map.keys().next() {
            return Err(err(format!("{at}: stage {name}: unknown key {key}")));
        }
        let rules = self.pairs(&format!("{at}: stage {name}"), scope, pairs, depth, rewrite)?;
        out.push(Section {
            name,
            repeat,
            before_regions,
            rules: Rules::Rewrites(rules),
        });
        Ok(())
    }

    fn pairs<V>(
        &self,
        at: &str,
        scope: &Scope,
        list: Value,
        depth: usize,
        value: fn(&Scope, Value) -> Result<V, LoadError>,
    ) -> Result<Vec<Pair<V>>, LoadError> {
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
                    return Err(err(format!("{at}: use names a stages entry")));
                };
                let stages = scope
                    .stages
                    .get(&used)
                    .ok_or_else(|| err(format!("{at}: unknown stages {used}")))?;
                if depth > 16 {
                    return Err(err(format!("{at}: use is nested too deep")));
                }
                out.extend(self.pairs(at, scope, stages.clone(), depth + 1, value)?);
                continue;
            }
            let fail = |e: LoadError| err(format!("{at}: {key:?}: {}", e.0));
            let text = match &v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            out.push(Pair {
                rule: syntax::rule(&key).map_err(fail)?,
                value: value(scope, v).map_err(fail)?,
                origin: at.to_owned(),
                text,
            });
        }
        Ok(out)
    }
}

fn is_stage(v: &Value) -> bool {
    matches!(v, Value::Object(m) if m.contains_key("stage"))
}

fn rewrite(scope: &Scope, value: Value) -> Result<Rewrite, LoadError> {
    let Value::String(value) = value else {
        return Err(err("a rewrite is pattern: template"));
    };
    match syntax::rewrite(&value)? {
        Rewrite::Build {
            append,
            templates,
            unique,
            notes,
        } => Ok(Rewrite::Build {
            append,
            templates: templates
                .into_iter()
                .map(|t| expand(scope, t))
                .collect::<Result<_, _>>()?,
            unique,
            notes,
        }),
        call => Ok(call),
    }
}

/// The template with each `%shape(args)` replaced by the shape's body.
fn expand(scope: &Scope, template: Template) -> Result<Template, LoadError> {
    let kids = |kids: Vec<Template>| {
        kids.into_iter()
            .map(|k| expand(scope, k))
            .collect::<Result<Vec<_>, _>>()
    };
    Ok(match template {
        Template::Shape { name, args } => {
            let (params, body) = scope
                .shapes
                .get(&name)
                .ok_or_else(|| err(format!("unknown shape %{name}")))?;
            if args.len() != params.len() {
                return Err(err(format!("%{name} takes {} arguments", params.len())));
            }
            expand(scope, body.clone().with_args(params, &args))?
        }
        Template::Node {
            kind,
            optional,
            items,
        } => Template::Node {
            kind,
            optional,
            items: items
                .into_iter()
                .map(|item| match item {
                    TemplateItem::Kid { field, template } => Ok(TemplateItem::Kid {
                        field,
                        template: expand(scope, template)?,
                    }),
                    other => Ok(other),
                })
                .collect::<Result<_, LoadError>>()?,
        },
        Template::Spread { name, kids: k } => Template::Spread {
            name,
            kids: kids(k)?,
        },
        other => other,
    })
}

/// A group rule's value by its shape: a map from edge kinds to targets, or
/// expressions.
fn group_value(_: &Scope, value: Value) -> Result<GroupValue, LoadError> {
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

fn expressions(value: Value, out: &mut Vec<super::spec::Expr>) -> Result<(), LoadError> {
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
fn edge(kind: &str, value: Value) -> Result<Edge, LoadError> {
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
/// same file's first, then data the file uses. A list reference splices in.
fn data_spec(
    v: &Value,
    raw: &Map<String, Value>,
    used: &BTreeMap<String, DataSpec>,
    depth: usize,
) -> Result<DataSpec, LoadError> {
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
                Some(v) => data_spec(v, raw, used, depth + 1)?,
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
