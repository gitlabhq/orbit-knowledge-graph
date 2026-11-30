//! A rule program as typed values: what the rule files say, with every
//! string parsed and no name resolved. The YAML reader builds one; any
//! client can build one directly.

use std::collections::BTreeMap;

pub use super::program::BudgetSpec;

pub struct Program {
    pub pipeline: Pipeline,
    pub shared: File,
    /// Each language's own rules, then the family's: every member's together.
    pub langs: Vec<Option<File>>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    pub scopes: Vec<String>,
    pub edges: Vec<String>,
    #[serde(default)]
    pub edge_attributes: BTreeMap<String, String>,
    pub tree_sets: BTreeMap<String, String>,
    pub kinds: Vec<String>,
    #[serde(default)]
    pub modules: BTreeMap<String, Roles>,
    pub phases: Vec<Phase>,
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
    type Error = crate::error::LoadError;

    fn try_from(src: String) -> Result<Self, Self::Error> {
        let (module, name) = super::syntax::function(&src)?;
        Ok(Self { module, name })
    }
}

#[derive(Debug, Clone, Default)]
pub struct File {
    pub data: BTreeMap<String, DataSpec>,
    pub shapes: BTreeMap<String, Shape>,
    pub defs: Vec<Def>,
    pub phases: BTreeMap<String, Vec<Section>>,
    pub tables: BTreeMap<String, TableSpec>,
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
    pub fn error(self, why: impl std::fmt::Display) -> crate::error::LoadError {
        crate::error::LoadError(format!("at {}: {why}", self.0))
    }
}

/// `name(params): expression`, or a map from rule to expression tried on
/// the first argument.
#[derive(Debug, Clone)]
pub struct Def {
    pub name: String,
    pub params: Vec<String>,
    pub body: DefBody,
    pub origin: String,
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
    pub repeat: bool,
    /// Runs over the trees mounted in the file, before each tree's own
    /// rules, instead of over the file's own tree.
    pub before_mounts: bool,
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

/// A row shape the export writes: its table, its columns in order, values
/// only its id reads, how the id is made from those names, the table each
/// expected column's value must be a row of, and the column whose rows a
/// row follows.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableSpec {
    pub table: String,
    pub columns: Vec<String>,
    #[serde(default)]
    pub keys: Vec<String>,
    pub id: Option<IdSpec>,
    #[serde(default)]
    pub expect: BTreeMap<String, String>,
    pub follows: Option<String>,
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdSpec {
    pub seed: String,
    pub parts: Vec<String>,
}
