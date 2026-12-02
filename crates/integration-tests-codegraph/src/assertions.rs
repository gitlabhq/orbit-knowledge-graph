use serde::Deserialize;
use serde::de;
use std::collections::{BTreeMap, HashMap};
use std::fmt;

#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawFixtureFile")]
pub struct FixtureFile {
    pub path: String,
    pub content: Vec<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFixtureFile {
    path: String,

    #[serde(default, deserialize_with = "optional_joined_parts")]
    content: Option<String>,
    content_base64: Option<String>,
}

impl TryFrom<RawFixtureFile> for FixtureFile {
    type Error = String;

    fn try_from(raw: RawFixtureFile) -> Result<Self, String> {
        let content = match (raw.content, raw.content_base64) {
            (Some(text), None) => text.into_bytes(),
            (None, Some(encoded)) => {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|e| format!("{}: invalid content_base64: {e}", raw.path))?
            }
            _ => {
                return Err(format!(
                    "{}: set exactly one of content and content_base64",
                    raw.path
                ));
            }
        };
        Ok(Self {
            path: raw.path,
            content,
        })
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Content {
    Text(String),
    Parts(Vec<Part>),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Part {
    Text(String),
    Repeat { repeat: usize, text: String },
}

fn optional_joined_parts<'de, D: de::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    joined_parts(deserializer).map(Some)
}

fn joined_parts<'de, D: de::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    Ok(match Content::deserialize(deserializer)? {
        Content::Text(text) => text,
        Content::Parts(parts) => parts
            .into_iter()
            .map(|part| match part {
                Part::Text(text) => text,
                Part::Repeat { repeat, text } => (0..repeat)
                    .map(|i| {
                        text.replace("{i+1}", &(i + 1).to_string())
                            .replace("{i}", &i.to_string())
                    })
                    .collect(),
            })
            .collect(),
    })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestSuite {
    pub name: String,
    #[serde(default)]
    pub pipeline: Option<String>,
    #[serde(default)]
    pub fixtures: Vec<FixtureFile>,
    #[serde(default)]
    pub fixture_tree: Option<String>,
    /// When true, emit detailed engine/resolver trace events to stderr.
    #[serde(default)]
    pub trace: bool,
    /// `default` indexes with the production budgets of config/default.yaml;
    /// `unlimited` or unset, no budget applies.
    #[serde(default)]
    pub limits: Option<String>,
    /// Overrides the `max_tree_depth` of `limits`, so a suite can cut a file
    /// at a small depth that the per-file budgets still walk in time.
    #[serde(default)]
    pub max_tree_depth: Option<usize>,
    /// Per-budget millisecond overrides on top of `limits`, by budget name.
    #[serde(default)]
    pub budgets: BTreeMap<String, u64>,
    /// Checks on the exported Arrow rows of the first index, by table.
    #[serde(default)]
    pub rows: BTreeMap<String, Vec<RowsCheck>>,
    #[serde(default)]
    pub graph: GraphCheck,
    /// The files the budgets must skip, each with the label of the limit
    /// that stopped it when one guard must fire; the suite fails when the
    /// engine skips any other set.
    #[serde(default)]
    pub skipped: Vec<SkippedFile>,
    /// The files the budgets must keep but cut short, in the same form as
    /// `skipped`; the suite fails when the engine limits any other set.
    #[serde(default)]
    pub limited: Vec<SkippedFile>,
    #[serde(default)]
    pub tests: Vec<TestCase>,
    /// Incremental re-index steps; only the incremental runner executes them.
    #[serde(default)]
    pub steps: Vec<IncrementalStep>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncrementalStep {
    pub name: String,
    /// Save the graph and reload it from the snapshot before this step; a
    /// later snapshot step stages over the suite's snapshot, as a reindex does.
    #[serde(default)]
    pub snapshot: bool,
    #[serde(default)]
    pub add: Vec<FixtureFile>,
    #[serde(default)]
    pub modify: Vec<FixtureFile>,
    #[serde(default)]
    pub remove: Vec<String>,
    #[serde(default)]
    pub tests: Vec<TestCase>,
    #[serde(default)]
    pub rows: BTreeMap<String, Vec<RowsCheck>>,
    #[serde(default)]
    pub graph: GraphCheck,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphCheck {
    #[serde(default)]
    pub edges: BTreeMap<String, Vec<(String, String)>>,
    #[serde(default)]
    pub nodes: BTreeMap<String, NodesCheck>,
    #[serde(default)]
    pub counters: Vec<CounterCheck>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CounterCheck {
    #[serde(default)]
    pub tree: Option<String>,
    pub phase: String,
    pub sum: Vec<String>,
    #[serde(default)]
    pub calls: Option<Bound>,
    #[serde(default)]
    pub hits: Option<Bound>,
    #[serde(default)]
    pub misses: Option<Bound>,
    #[serde(default)]
    pub cycles: Option<Bound>,
}

impl GraphCheck {
    pub fn is_empty(&self) -> bool {
        self.edges.is_empty() && self.nodes.is_empty() && self.counters.is_empty()
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodesCheck {
    #[serde(default)]
    pub names: Option<Vec<String>>,
    #[serde(default)]
    pub at_least: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Bound {
    Exact(u64),
    AtMost(String),
}

impl Bound {
    pub fn holds(&self, n: u64) -> bool {
        match self {
            Bound::Exact(want) => *want == n,
            Bound::AtMost(text) => text
                .strip_prefix("<=")
                .and_then(|m| m.trim().parse::<u64>().ok())
                .is_some_and(|max| n <= max),
        }
    }
}

/// The rows of one table, as display strings of `columns`, sorted: kept
/// where every `where` column has its value, deduplicated when `distinct`,
/// then compared with `equals` or counted against `count`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowsCheck {
    pub columns: Vec<String>,
    #[serde(default, rename = "where")]
    pub filter: BTreeMap<String, String>,
    #[serde(default)]
    pub distinct: bool,
    #[serde(default)]
    pub equals: Option<Vec<Vec<String>>>,
    #[serde(default)]
    pub count: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SkippedFile {
    pub path: String,
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TestCase {
    pub name: String,
    #[serde(default)]
    pub severity: Severity,
    #[serde(default)]
    pub skip: bool,
    #[serde(default)]
    pub expect: Expect,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub debug: bool,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub assert: Vec<Assert>,
    #[serde(default)]
    pub queries: Vec<QueryBlock>,
}

impl TestCase {
    pub fn all_queries(&self) -> Vec<QueryBlock> {
        let mut blocks = Vec::new();
        if let Some(q) = &self.query {
            blocks.push(QueryBlock {
                query: q.clone(),
                assert: self.assert.clone(),
            });
        }
        blocks.extend(self.queries.iter().cloned());
        blocks
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QueryBlock {
    pub query: String,
    pub assert: Vec<Assert>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Expect {
    #[default]
    Pass,
    Fail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    #[default]
    Error,
    Warning,
}

impl fmt::Display for Severity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Severity::Error => f.write_str("ERROR"),
            Severity::Warning => f.write_str("WARN"),
        }
    }
}

/// An assertion with optional `where` filter and `not` negation.
///
/// ```yaml
/// - { row_count: 3 }
/// - { where: { file: "main.py" }, row_count: 2 }
/// - { not: true, row: { name: "Foo" } }
/// - { not: true, match: { field: fqn, pattern: "bad.*" } }
/// ```
#[derive(Debug, Clone)]
pub struct Assert {
    pub filter: Option<HashMap<String, String>>,
    pub negate: bool,
    pub check: AssertCheck,
}

impl<'de> Deserialize<'de> for Assert {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        let mut value: serde_json::Value = Deserialize::deserialize(deserializer)?;
        let filter = value
            .as_object_mut()
            .and_then(|m| m.remove("where"))
            .map(serde_json::from_value)
            .transpose()
            .map_err(de::Error::custom)?;
        let negate = value
            .as_object_mut()
            .and_then(|m| m.remove("not"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let check: AssertCheck = serde_json::from_value(value).map_err(de::Error::custom)?;
        Ok(Assert {
            filter,
            negate,
            check,
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum AssertCheck {
    Empty {
        empty: bool,
    },
    RowCount {
        row_count: i64,
    },
    CountEquals {
        count_equals: FieldValueArgs,
    },
    CountGte {
        count_gte: FieldValueArgs,
    },
    Match {
        #[serde(rename = "match")]
        match_args: MatchArgs,
    },
    Row {
        row: HashMap<String, serde_json::Value>,
    },
    NoNulls {
        no_nulls: String,
    },
    Unique {
        unique: String,
    },
    ColumnValues {
        column_values: ColumnValuesArgs,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct FieldValueArgs {
    pub field: String,
    pub value: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MatchArgs {
    pub field: String,
    pub pattern: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ColumnValuesArgs {
    pub field: String,
    pub values: Vec<String>,
}
