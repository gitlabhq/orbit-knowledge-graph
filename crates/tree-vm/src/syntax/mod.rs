pub(crate) mod grammar;
pub(crate) mod read;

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
        let (module, name) = crate::syntax::grammar::function(&src)?;
        Ok(Self { module, name })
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
    pub body: Template,
    pub src: String,
}

#[derive(Debug, Clone)]
pub struct Line {
    pub src: String,
    pub expr: Expr,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct At(pub usize);

impl PartialEq for At {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl At {
    pub fn error(self, why: impl std::fmt::Display) -> crate::base::error::Error {
        crate::base::error::Error(format!("at {}: {why}", self.0))
    }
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
    Expr(Line),
    Cases(Vec<(Rule, Line)>),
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
    Rewrites(Vec<Pair<Rewrite>>),
    Group(Vec<Pair<Value>>),
}

#[derive(Debug, Clone)]
pub struct Pair<V> {
    pub rule: Rule,
    pub value: V,
    pub origin: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    pub pattern: Option<Pattern>,
    pub step: Option<Step>,
    pub when: Option<Expr>,
    pub src: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub kind: String,
    pub lacking: Option<String>,
    pub target: String,
}

#[derive(Debug, Clone)]
pub enum Value {
    Exprs(Vec<Line>),
    Edges(Vec<Edge>),
}

#[derive(Debug, Clone)]
pub struct Edge {
    pub kind: String,
    pub to: Line,
    pub from: Option<Line>,
    pub attributes: Vec<(String, Line)>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Rewrite {
    Expr(Expr),
    Build {
        append: bool,
        templates: Vec<Template>,
        unique: Option<Pattern>,
        notes: Vec<Note>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Note {
    pub key: String,
    pub on: Option<String>,
    pub value: NoteValue,
}

#[derive(Debug, Clone, PartialEq)]
pub enum NoteValue {
    Expr(Expr),
    Text(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    Name(String),
    Quoted(String),
    Data(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Test {
    pub negate: bool,
    pub kinds: Vec<Kind>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Text {
    Literal(String),
    Prefix(String),
    Regex(String),
    Data(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Pattern {
    NodeSpec {
        kind: Kind,
        optional: bool,
        items: Vec<Item>,
    },
    Cap {
        name: String,
        optional: bool,
        test: Option<Test>,
        guard: Option<Box<Pattern>>,
    },
    Var {
        name: String,
        test: Option<Test>,
    },
    Not(Box<Pattern>),
    Desc {
        stop: Option<Test>,
        inner: Box<Pattern>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    Flag {
        name: String,
        absent: bool,
    },
    Text(Text),
    Kid {
        field: Option<String>,
        optional: bool,
        pattern: Pattern,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Template {
    NodeSpec {
        kind: String,
        at: At,
        optional: bool,
        items: Vec<TemplateItem>,
    },
    Cap {
        name: String,
        at: At,
        rekind: Option<Rekind>,
    },
    Var {
        name: String,
        at: At,
        test: Option<Test>,
        rekind: Option<Rekind>,
    },
    Spread {
        name: String,
        at: At,
        kids: Vec<Template>,
    },
    Shape {
        name: String,
        at: At,
        args: Vec<ShapeArg>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum TemplateItem {
    Literal(String),
    Text {
        name: String,
        at: At,
        expr: Expr,
    },
    Kid {
        field: Option<String>,
        template: Template,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Rekind {
    pub kind: String,
    pub leaf: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ShapeArg {
    pub name: String,
    pub variadic: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Capture(String, At),
    Name(String, At),
    Data(String, At),
    Str(String),
    Num(u32),
    Bool(bool),
    Opaque,
    None,
    Call(Call),
    Or(Box<Expr>, Box<Expr>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Call {
    pub at: At,
    pub module: Option<String>,
    pub name: String,
    pub piped: Option<Box<Expr>>,
    pub args: Vec<Arg>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Arg {
    Expr(Expr),
    Lambda(String, Expr),
    Named(String, Expr),
    Index(Index),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Index {
    pub pattern: Pattern,
    pub key: Option<Expr>,
    pub label: (String, Option<String>),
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
