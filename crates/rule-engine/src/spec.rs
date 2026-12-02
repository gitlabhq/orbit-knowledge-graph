//! A rule program as typed values: what the rule files say, with every
//! string parsed and no name resolved. The YAML reader builds one; any
//! client can build one directly.

use std::collections::BTreeMap;

pub use super::program::BudgetSpec;

pub struct Program {
    pub pipeline: Pipeline,
    /// The modules that apply to every tree, composed.
    pub shared: Set,
    /// Each rule set, then the one for the trees of whole sets.
    pub sets: Vec<Set>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    /// The layers modules apply in, first to last.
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

/// How pipeline.yaml fills one module's kind and tag roles.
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
    /// `children_first` walks each tree's children before their parent.
    #[serde(default)]
    pub order: Option<String>,
    #[serde(default)]
    pub until: Option<String>,
    #[serde(default)]
    pub builds: bool,
    /// Definitions the phase gives, each a function or another definition.
    #[serde(default)]
    pub define: BTreeMap<String, Function>,
    #[serde(default)]
    pub budget: BudgetSpec,
}

/// `mod.module.function`, or a definition's name.
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(try_from = "String")]
pub struct Function {
    pub module: Option<String>,
    pub name: String,
}

impl TryFrom<String> for Function {
    type Error = crate::Error;

    fn try_from(src: String) -> Result<Self, Self::Error> {
        let (module, name) = super::syntax::function(&src)?;
        Ok(Self { module, name })
    }
}

/// A rule set: its modules' data, the definitions of those not shared,
/// and per phase every stage in order.
#[derive(Debug, Clone, Default)]
pub struct Set {
    pub data: BTreeMap<String, DataSpec>,
    pub defs: Vec<Def>,
    pub phases: BTreeMap<String, Vec<Placed>>,
    /// Row shapes by name: the names of the values a row carries, in order.
    pub rows: BTreeMap<String, Vec<String>>,
}

/// A stage in its rule set, with its module's shapes and whether the
/// module applies to every tree.
#[derive(Debug, Clone)]
pub struct Placed {
    pub section: Section,
    pub shapes: std::sync::Arc<BTreeMap<String, Shape>>,
    pub shared: bool,
}

/// `%name(params)`: a template whose parameters name its arguments' captures.
#[derive(Debug, Clone)]
pub struct Shape {
    pub params: Vec<String>,
    pub body: Template,
    pub src: String,
}

/// An expression and the string it was parsed from, which its offsets index.
#[derive(Debug, Clone)]
pub struct Line {
    pub src: String,
    pub expr: Expr,
}

/// A byte offset into the string a value was parsed from, for errors.
#[derive(Debug, Clone, Copy, Default)]
pub struct At(pub usize);

// Values written alike are equal wherever they are written.
impl PartialEq for At {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl At {
    pub fn error(self, why: impl std::fmt::Display) -> crate::Error {
        crate::Error(format!("at {}: {why}", self.0))
    }
}

/// `name(params): expression`, or a map from rule to expression tried on
/// the first argument.
#[derive(Debug, Clone)]
pub struct Def {
    pub name: String,
    pub params: Vec<String>,
    pub body: DefBody,
    /// The module and layer that define it.
    pub origin: String,
    /// Written `override name(...)`: it replaces an earlier definition.
    pub replaces: bool,
    pub cache: Cache,
}

/// `cache: off | on | lru(n)`: whether a definition's results are kept
/// through the tree's walk, and how many; `lru(4096)` unless declared.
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

/// A stage of rewrites, every one of which can fire, or a group of rules,
/// whose first that holds fires.
#[derive(Debug, Clone)]
pub struct Section {
    pub name: String,
    /// The module that writes it.
    pub module: String,
    pub repeat: bool,
    /// Runs over the trees mounted in an input's tree, before each tree's
    /// own rules, instead of over the input's own tree.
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
    /// Where the pair is and its value as written, for reports.
    pub origin: String,
    pub text: String,
}

/// `pattern [--kind [!attribute]--> $T] [when guard]`, or `_` for any value.
#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    pub pattern: Option<Pattern>,
    pub step: Option<Step>,
    pub when: Option<Expr>,
    /// The rule as written, for reports.
    pub src: String,
}

/// Follows the matched node's edges of `kind`, lacking `lacking`, binding each target to `target`.
#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub kind: String,
    pub lacking: Option<String>,
    pub target: String,
}

/// A group rule's value: expressions whose union it writes, or edges.
#[derive(Debug, Clone)]
pub enum Value {
    Exprs(Vec<Line>),
    Edges(Vec<Edge>),
}

/// An edge of `kind` to `to`, from `from` or the innermost scope, with attribute values.
#[derive(Debug, Clone)]
pub struct Edge {
    pub kind: String,
    pub to: Line,
    pub from: Option<Line>,
    pub attributes: Vec<(String, Line)>,
}

/// A rewrite's value: an expression, or trees to build in place of the
/// node or under it, and tags.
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

/// `#key[@kind]=value`.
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

/// `[!]kind|kind...`; `_*_named` among them asks for a named node.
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
    Node {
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
    Node {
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
    /// `%shape(args)`: the shape's body over the arguments' captures.
    Shape {
        name: String,
        at: At,
        args: Vec<ShapeArg>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum TemplateItem {
    Literal(String),
    /// `@$name | f | ...`: the text of an expression on the capture.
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

/// `->kind` renames the copied kind; `=>kind` also drops a variadic's children.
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
    /// A bare word: a parameter, or a call with no arguments.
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

/// `[piped |] [mod.module.]name(args)`.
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
    /// `x => body`.
    Lambda(String, Expr),
    /// `name: value`, a row shape's value.
    Named(String, Expr),
    /// `'pattern' [by key]`, a declared index.
    Index(Index),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Index {
    pub pattern: Pattern,
    pub key: Option<Expr>,
    /// The pattern and key as written, which name the index.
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
    /// Every scalar as text, lists flattened in order.
    pub fn texts(&self) -> Vec<String> {
        match self {
            DataSpec::Bool(b) => vec![b.to_string()],
            DataSpec::Num(n) => vec![n.to_string()],
            DataSpec::Str(s) => vec![s.clone()],
            DataSpec::List(items) => items.iter().flat_map(DataSpec::texts).collect(),
        }
    }
}
