pub(crate) mod parse;
pub(crate) mod read;

pub use parse::Parsed;

use std::collections::BTreeMap;

#[derive(serde::Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
#[derive(Debug)]
pub struct BudgetSpec {
    pub label: Option<String>,
    pub tree: Option<String>,
    pub scope: Option<String>,
}

pub struct Program {
    pub pipeline: Pipeline,
    pub shared: Set,
    pub sets: Vec<Set>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    pub layers: Vec<String>,
    pub scopes: Vec<String>,
    pub edges: Vec<String>,
    #[serde(default)]
    pub edge_attributes: BTreeMap<String, String>,
    pub tree_sets: BTreeMap<String, String>,
    pub kinds: Vec<String>,
    #[serde(default)]
    pub modules: BTreeMap<String, Roles>,
    pub phases: Vec<Phase>,
    #[serde(default)]
    pub groups: Vec<Group>,
    #[serde(default)]
    pub parse: BudgetSpec,
    #[serde(default)]
    pub stubs: Option<StubSpec>,
}

#[derive(serde::Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[derive(Debug)]
pub struct StubSpec {
    pub kind: String,
    pub tag: String,
    pub unread: String,
    pub killed: BTreeMap<String, String>,
    pub other: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    pub name: String,
    pub phases: Vec<String>,
    pub until: String,
    #[serde(default)]
    pub max_passes: Option<usize>,
}

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Roles {
    #[serde(default)]
    pub kinds: BTreeMap<String, String>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Phase {
    pub name: String,
    pub walks: Vec<String>,
    #[serde(default)]
    pub reads: Vec<String>,
    #[serde(default)]
    pub order: Option<String>,
    #[serde(default)]
    pub until: Option<String>,
    #[serde(default)]
    pub builds: bool,
    #[serde(default)]
    pub define: BTreeMap<String, Function>,
    #[serde(default)]
    pub budget: BudgetSpec,
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(try_from = "String")]
pub struct Function {
    pub module: Option<String>,
    pub name: String,
}

impl TryFrom<String> for Function {
    type Error = crate::base::error::Error;

    fn try_from(src: String) -> Result<Self, Self::Error> {
        let parsed = parse::parse(parse::Rule::function, "function", &src)?;
        let path = parsed.top();
        let mut parts = path.children().map(parse::text);
        Ok(match parts.next() {
            Some(module) => Self {
                module: Some(module.to_owned()),
                name: parts
                    .next()
                    .expect("a module path names a function")
                    .to_owned(),
            },
            None => Self {
                module: None,
                name: parse::text(path).to_owned(),
            },
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct Set {
    pub data: BTreeMap<String, DataSpec>,
    pub defs: Vec<Def>,
    pub phases: BTreeMap<String, Vec<Placed>>,
    pub rows: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct Placed {
    pub section: Section,
    pub shapes: std::sync::Arc<BTreeMap<String, Shape>>,
    pub shared: bool,
}

#[derive(Debug, Clone)]
pub struct Shape {
    pub params: Vec<String>,
    pub body: Parsed,
}

#[derive(Debug, Clone)]
pub struct Def {
    pub name: String,
    pub params: Vec<String>,
    pub body: DefBody,
    pub origin: String,
    pub replaces: bool,
    pub cache: Cache,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cache {
    Off,
    On,
    Lru(u32),
}

impl Default for Cache {
    fn default() -> Self {
        Cache::Lru(4096)
    }
}

#[derive(Debug, Clone)]
pub enum DefBody {
    Expr(Parsed),
    Cases(Vec<(Parsed, Parsed)>),
}

#[derive(Debug, Clone)]
pub struct Section {
    pub name: String,
    pub module: String,
    pub repeat: bool,
    pub mounted: bool,
    pub rules: Rules,
}

#[derive(Debug, Clone)]
pub enum Rules {
    Rewrites(Vec<Pair<Parsed>>),
    Group(Vec<Pair<Value>>),
}

#[derive(Debug, Clone)]
pub struct Pair<V> {
    pub rule: Parsed,
    pub value: V,
    pub origin: String,
    pub text: String,
}

#[derive(Debug, Clone)]
pub enum Value {
    Exprs(Vec<Parsed>),
    Edges(Vec<Edge>),
}

#[derive(Debug, Clone)]
pub struct Edge {
    pub kind: String,
    pub to: Parsed,
    pub from: Option<Parsed>,
    pub attributes: Vec<(String, Parsed)>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DataSpec {
    Bool(bool),
    Num(u32),
    Str(String),
    List(Vec<DataSpec>),
}

impl DataSpec {
    pub fn texts(&self) -> Vec<String> {
        match self {
            DataSpec::Bool(b) => vec![b.to_string()],
            DataSpec::Num(n) => vec![n.to_string()],
            DataSpec::Str(s) => vec![s.clone()],
            DataSpec::List(items) => items.iter().flat_map(DataSpec::texts).collect(),
        }
    }
}
