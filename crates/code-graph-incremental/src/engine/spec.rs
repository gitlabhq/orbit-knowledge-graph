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
    pub defs: Vec<Def>,
    pub phases: BTreeMap<String, Vec<Section>>,
    pub tables: BTreeMap<String, TableSpec>,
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
    Expr(Expr),
    Cases(Vec<(Rule, Expr)>),
}

/// A stage of rewrites, every one of which can fire, or a group of rules,
/// whose first that holds fires.
#[derive(Debug, Clone)]
pub struct Section {
    pub name: String,
    pub repeat: bool,
    /// Runs inside the file's regions, before each region's own rules,
    /// instead of over the file's own nodes.
    pub before_regions: bool,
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
    Exprs(Vec<Expr>),
    Edges(Vec<Edge>),
}

/// An edge of `kind` to `to`, from `from` or the innermost scope, with attribute values.
#[derive(Debug, Clone)]
pub struct Edge {
    pub kind: String,
    pub to: Expr,
    pub from: Option<Expr>,
    pub attributes: Vec<(String, Expr)>,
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
        optional: bool,
        items: Vec<TemplateItem>,
    },
    Cap {
        name: String,
        rekind: Option<Rekind>,
    },
    Var {
        name: String,
        test: Option<Test>,
        rekind: Option<Rekind>,
    },
    Spread {
        name: String,
        kids: Vec<Template>,
    },
    /// `%shape(args)`, which the reader expands.
    Shape {
        name: String,
        args: Vec<ShapeArg>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum TemplateItem {
    Literal(String),
    /// `@$name | f | ...`: the text of an expression on the capture.
    Text {
        name: String,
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
    Capture(String),
    /// A bare word: a parameter, or a call with no arguments.
    Name(String),
    Data(String),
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

impl Pattern {
    /// Whether the pattern reads data, so it compiles once per language.
    pub fn reads_data(&self) -> bool {
        let test = |t: &Option<Test>| {
            t.iter()
                .flat_map(|t| &t.kinds)
                .any(|k| matches!(k, Kind::Data(_)))
        };
        match self {
            Pattern::Node { kind, items, .. } => {
                matches!(kind, Kind::Data(_))
                    || items.iter().any(|item| match item {
                        Item::Text(Text::Data(_)) => true,
                        Item::Kid { pattern, .. } => pattern.reads_data(),
                        _ => false,
                    })
            }
            Pattern::Cap { test: t, guard, .. } => {
                test(t) || guard.as_ref().is_some_and(|g| g.reads_data())
            }
            Pattern::Var { test: t, .. } => test(t),
            Pattern::Not(inner) => inner.reads_data(),
            Pattern::Desc { stop, inner } => test(stop) || inner.reads_data(),
        }
    }
}

impl Template {
    /// The template with each capture named by a parameter replaced by its argument.
    pub fn with_args(self, params: &[String], args: &[ShapeArg]) -> Template {
        let arg = |name: &str| params.iter().position(|p| p == name).map(|at| &args[at]);
        match self {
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
                        TemplateItem::Text { name, expr } => TemplateItem::Text {
                            name: arg(&name).map_or(name, |a| a.name.clone()),
                            expr: expr.with_args(params, args),
                        },
                        TemplateItem::Kid { field, template } => TemplateItem::Kid {
                            field,
                            template: template.with_args(params, args),
                        },
                        literal => literal,
                    })
                    .collect(),
            },
            Template::Cap { name, rekind } => match arg(&name) {
                Some(a) if a.variadic => Template::Var {
                    name: a.name.clone(),
                    test: None,
                    rekind,
                },
                Some(a) => Template::Cap {
                    name: a.name.clone(),
                    rekind,
                },
                None => Template::Cap { name, rekind },
            },
            Template::Var { name, test, rekind } => Template::Var {
                name: arg(&name).map_or(name, |a| a.name.clone()),
                test,
                rekind,
            },
            Template::Spread { name, kids } => Template::Spread {
                name: arg(&name).map_or(name, |a| a.name.clone()),
                kids: kids
                    .into_iter()
                    .map(|k| k.with_args(params, args))
                    .collect(),
            },
            shape @ Template::Shape { .. } => shape,
        }
    }
}

impl Expr {
    fn with_args(self, params: &[String], args: &[ShapeArg]) -> Expr {
        let rename = |name: String| match params.iter().position(|p| *p == name) {
            Some(at) => args[at].name.clone(),
            None => name,
        };
        let each = |e: Expr| e.with_args(params, args);
        match self {
            Expr::Capture(name) => Expr::Capture(rename(name)),
            Expr::Call(call) => Expr::Call(Call {
                piped: call.piped.map(|p| Box::new(each(*p))),
                args: call
                    .args
                    .into_iter()
                    .map(|a| match a {
                        Arg::Expr(e) => Arg::Expr(each(e)),
                        Arg::Lambda(x, e) => Arg::Lambda(x, each(e)),
                        Arg::Named(n, e) => Arg::Named(n, each(e)),
                        index => index,
                    })
                    .collect(),
                ..call
            }),
            Expr::Or(a, b) => Expr::Or(Box::new(each(*a)), Box::new(each(*b))),
            other => other,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DataSpec {
    Bool(bool),
    Num(u32),
    Str(String),
    List(Vec<DataSpec>),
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
