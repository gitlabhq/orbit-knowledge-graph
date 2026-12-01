//! The rows of the `export` phase as the ontology's local tables: batched by
//! table, with the envelope's columns and ids, checked against the ontology.

use std::borrow::Cow;
use std::hash::{Hash, Hasher};

use arrow::record_batch::RecordBatch;
use ontology::{DataType, Ontology};
use orbit_arrow::{BatchBuilder, ColumnSpec, ColumnType};
use rustc_hash::{FxHashMap, FxHashSet, FxHasher};

use crate::driver::{Report, State};
use crate::error::Error;
use rule_engine::Engine;
use rule_engine::function;
use rule_engine::sentinel::Sentinel;
use rule_engine::session::{Reindexing, Session};
use rule_engine::{Cx, Function, Loc, Module, Row, Trees, Val, Vals};

/// The rows backend: rules write rows with `row(shape, node, column: value,
/// ...)`, and each run keeps them until the export takes them.
pub struct Rows;

impl Module for Rows {
    const NAME: &'static str = "tables";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

static FUNCTIONS: &[Function<Rows>] = &[function!(Effect, "row", [shape, set, rest], |cx, a| {
    write_rows(cx, a);
    Vals::new()
})];

/// One row per combination of the column values; a column with no value is
/// empty.
fn write_rows(cx: &mut Cx<'_, '_, Rows>, a: &[Vals]) {
    let Some(at) = a[1].first().and_then(|v| v.loc()) else {
        return;
    };
    let Some(&Val::Sym(shape)) = a[0].first() else {
        return;
    };
    let cols = &a[2..];
    let total: usize = cols.iter().map(|v| v.len().max(1)).product();
    for mut n in 0..total {
        let values = cols
            .iter()
            .map(|v| {
                let len = v.len().max(1);
                let value = v.get(n % len).copied();
                n /= len;
                value
            })
            .collect();
        cx.emit_row(Row {
            shape: rule_engine::Id::new(shape),
            at,
            values,
        });
    }
}

/// Per-table column specs that replace the ontology's, such as the indexer's
/// dictionary-encoded strings and version columns.
#[derive(Clone, Default)]
pub struct ExportConfig {
    pub schemas: std::collections::HashMap<String, Vec<ColumnSpec>>,
}

/// A value the caller hands in with every export.
#[derive(Clone, Copy)]
pub enum Scalar<'a> {
    Int(i64),
    Str(&'a str),
    Bool(bool),
}

impl Scalar<'_> {
    fn text(&self) -> Cow<'_, str> {
        match self {
            Scalar::Int(n) => Cow::Owned(n.to_string()),
            Scalar::Str(s) => Cow::Borrowed(s),
            Scalar::Bool(value) => Cow::Owned(value.to_string()),
        }
    }

    fn write(
        self,
        builder: &mut BatchBuilder,
        name: &str,
        column_type: ColumnType,
    ) -> Result<(), arrow::error::ArrowError> {
        match (self, column_type) {
            (Self::Int(value), ColumnType::TimestampMicros) => {
                builder.col(name)?.push_timestamp_micros(value)
            }
            (Self::Int(value), ColumnType::Int) => builder.col(name)?.push_int(value),
            (Self::Bool(value), ColumnType::Bool) => builder.col(name)?.push_bool(value),
            (Self::Str(value), ColumnType::Str | ColumnType::DictStr) => {
                builder.col(name)?.push_str(value)
            }
            _ => Err(arrow::error::ArrowError::SchemaError(format!(
                "invalid value for export column '{name}'"
            ))),
        }
    }
}

/// Named values every row carries, such as the project and branch being
/// indexed. A column no rule sets comes from here, and a value here wins over
/// a rule's own.
#[derive(Clone)]
pub struct Envelope<'a> {
    values: Vec<(&'a str, Scalar<'a>)>,
}

impl<'a> Envelope<'a> {
    pub fn new(values: impl IntoIterator<Item = (&'a str, Scalar<'a>)>) -> Self {
        Self {
            values: values.into_iter().collect(),
        }
    }

    fn get(&self, name: &str) -> Option<Scalar<'a>> {
        self.values
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| *v)
    }

    fn check(&self, tables: &Tables) -> Result<(), Error> {
        for name in &tables.envelope {
            if self.get(name).is_none() {
                let given: Vec<&str> = self.values.iter().map(|(n, _)| *n).collect();
                return Err(rule_engine::Error(format!(
                    "export refers to envelope value '{name}' but the caller gave {given:?}"
                ))
                .into());
            }
        }
        Ok(())
    }

    /// `FxHash` over `[prefix values.., seed, parts..]`, sign bit cleared: the
    /// same computation as code-graph's `compute_id`, so the same inputs give
    /// the same id in both pipelines.
    fn id(&self, prefix: &[String], seed: &str, parts: &[String]) -> i64 {
        let prefix: Vec<String> = prefix
            .iter()
            .filter_map(|name| self.get(name))
            .map(|v| v.text().into_owned())
            .collect();
        let components: Vec<&str> = prefix
            .iter()
            .map(String::as_str)
            .chain(std::iter::once(seed))
            .chain(parts.iter().map(String::as_str))
            .collect();
        let mut hasher = FxHasher::default();
        components.hash(&mut hasher);
        (hasher.finish() & 0x7FFF_FFFF_FFFF_FFFF) as i64
    }
}

/// Which rows an export writes: directories, the files this family owns, and
/// with `only` just the rows of those trees and the edges touching them.
pub struct Scope<'a> {
    pub include_directories: bool,
    pub owns_file: &'a dyn Fn(&str) -> bool,
    pub only: Option<&'a FxHashSet<rule_engine::Id<rule_engine::tree::Tree>>>,
}

impl Scope<'_> {
    pub fn all() -> Scope<'static> {
        Scope {
            include_directories: true,
            owns_file: &|_| true,
            only: None,
        }
    }

    fn writes(
        &self,
        entity: &str,
        ti: rule_engine::Id<rule_engine::tree::Tree>,
        label: &str,
    ) -> bool {
        let in_only = self.only.is_none_or(|only| only.contains(&ti));
        match entity {
            "Directory" => self.include_directories,
            "File" => (self.owns_file)(label) && in_only,
            _ => in_only,
        }
    }
}

/// The sink's section of the export rules: the table each row shape fills.
const SECTION: &str = include_str!("../../../config/tables.yaml");

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    id_prefix: Vec<String>,
    shapes: std::collections::BTreeMap<String, ShapeSpec>,
}

/// A row shape's table; values that only its id reads, how the id is made
/// from value names, the table each expected column's value must be a row
/// of, and the column whose rows a row follows.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ShapeSpec {
    table: String,
    id: Option<IdSpec>,
    #[serde(default)]
    keys: Vec<String>,
    #[serde(default)]
    expect: std::collections::BTreeMap<String, String>,
    follows: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct IdSpec {
    seed: String,
    parts: Vec<String>,
}

/// A row shape as the sink writes it, each name an index into a row's values.
struct Shape {
    table: usize,
    columns: Vec<(usize, String)>,
    id: Option<(String, Vec<usize>)>,
    expect: Vec<(usize, String)>,
    follows: Option<usize>,
}

impl Shape {
    fn new(
        name: &str,
        values: &[String],
        spec: &ShapeSpec,
        table: usize,
    ) -> Result<Self, rule_engine::Error> {
        let find = |what: &str| {
            values
                .iter()
                .position(|v| v == what)
                .ok_or_else(|| rule_engine::Error(format!("row shape {name}: no value {what}")))
        };
        for key in &spec.keys {
            find(key)?;
        }
        let id = match &spec.id {
            None => None,
            Some(id) => Some((
                id.seed.clone(),
                id.parts.iter().map(|p| find(p)).collect::<Result<_, _>>()?,
            )),
        };
        Ok(Self {
            table,
            columns: values
                .iter()
                .enumerate()
                .filter(|(_, v)| !spec.keys.contains(v))
                .map(|(i, v)| (i, v.clone()))
                .collect(),
            id,
            expect: spec
                .expect
                .iter()
                .map(|(c, t)| Ok((find(c)?, t.clone())))
                .collect::<Result<_, rule_engine::Error>>()?,
            follows: spec.follows.as_deref().map(find).transpose()?,
        })
    }

    fn column(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .find(|(_, c)| c == name)
            .map(|&(i, _)| i)
    }
}

struct Table {
    name: String,
    entity: String,
    specs: Vec<ColumnSpec>,
}

/// The ontology's local tables as the export rules fill them.
pub struct Tables {
    tables: Vec<Table>,
    shapes: Vec<Shape>,
    id_prefix: Vec<String>,
    envelope: Vec<String>,
    pub batch_bytes: usize,
}

fn column(name: &str, data_type: DataType, nullable: bool) -> ColumnSpec {
    ColumnSpec {
        name: name.to_string(),
        col_type: column_type(data_type),
        nullable,
    }
}

fn column_type(data_type: DataType) -> ColumnType {
    match data_type {
        DataType::Int => ColumnType::Int,
        DataType::Bool => ColumnType::Bool,
        DataType::DateTime => ColumnType::TimestampMicros,
        _ => ColumnType::Str,
    }
}

fn check_schema(mapped: &[ColumnSpec], schema: &[ColumnSpec]) -> Result<(), rule_engine::Error> {
    let names: FxHashSet<_> = schema.iter().map(|spec| &spec.name).collect();
    if names.len() != schema.len() {
        return Err(rule_engine::Error(
            "duplicate export schema column".to_string(),
        ));
    }
    for column in mapped {
        if !schema.iter().any(|spec| {
            spec.name == column.name
                && spec.nullable == column.nullable
                && (spec.col_type == column.col_type
                    || matches!(
                        (column.col_type, spec.col_type),
                        (ColumnType::Str, ColumnType::DictStr)
                    ))
        }) {
            return Err(rule_engine::Error(format!(
                "incompatible export schema column '{}'",
                column.name
            )));
        }
    }
    Ok(())
}

fn check_shape(table: &Table, shape: &Shape) -> Result<(), rule_engine::Error> {
    let has_id = table.specs.iter().any(|s| s.name == "id");
    if has_id != shape.id.is_some() {
        let need = if has_id { "need" } else { "take no" };
        return Err(rule_engine::Error(format!(
            "export rows of '{}' {need} an id",
            table.name
        )));
    }
    if let Some((_, name)) = shape
        .columns
        .iter()
        .find(|(_, c)| !table.specs.iter().any(|s| s.name == *c))
    {
        return Err(rule_engine::Error(format!(
            "export rows of '{}' set unknown column '{name}'",
            table.name
        )));
    }
    Ok(())
}

impl Tables {
    /// The ontology's tables, with `config`'s column specs in place of the
    /// ontology's where it gives them.
    pub fn load(
        engine: &Engine,
        ontology: &Ontology,
        config: &ExportConfig,
    ) -> Result<Self, rule_engine::Error> {
        let mut tables = Vec::new();
        for name in ontology.local_entity_names() {
            let table = ontology
                .get_node(name)
                .ok_or_else(|| rule_engine::Error(format!("ontology has no node '{name}'")))?
                .destination_table
                .clone();
            let specs = ontology
                .local_entity_fields(name)
                .ok_or_else(|| rule_engine::Error(format!("'{name}' is not a local entity")))?
                .iter()
                .map(|f| column(&f.name, f.data_type, f.nullable))
                .collect();
            tables.push(Table {
                name: table,
                entity: name.to_string(),
                specs,
            });
        }
        tables.push(Table {
            name: ontology
                .local_edge_table_name()
                .ok_or_else(|| rule_engine::Error("ontology has no local edge table".to_string()))?
                .to_string(),
            entity: String::new(),
            specs: ontology
                .local_edge_columns()
                .iter()
                .map(|c| column(&c.name, c.data_type, false))
                .collect(),
        });
        for table in &mut tables {
            if let Some(schema) = config.schemas.get(&table.name) {
                check_schema(&table.specs, schema)?;
                table.specs = schema.clone();
            }
        }
        let section: Section = orbit_utils::yaml::from_str(SECTION)
            .map_err(|e| rule_engine::Error(format!("config/tables.yaml: {e}")))?;
        let index = |name: &str| {
            tables.iter().position(|t| t.name == name).ok_or_else(|| {
                rule_engine::Error(format!("export rule names unknown table '{name}'"))
            })
        };
        let rows = engine.row_shapes();
        if let Some(extra) = section
            .shapes
            .keys()
            .find(|name| !rows.iter().any(|r| r.name == **name))
        {
            return Err(rule_engine::Error(format!(
                "config/tables.yaml: no row shape {extra}"
            )));
        }
        let shapes = rows
            .iter()
            .map(|row| {
                let spec = section.shapes.get(&row.name).ok_or_else(|| {
                    rule_engine::Error(format!("row shape {} fills no table", row.name))
                })?;
                let shape = Shape::new(&row.name, &row.values, spec, index(&spec.table)?)?;
                check_shape(&tables[shape.table], &shape)?;
                for (_, table) in &shape.expect {
                    index(table)?;
                }
                Ok(shape)
            })
            .collect::<Result<Vec<_>, rule_engine::Error>>()?;
        let mut envelope: Vec<String> = Vec::new();
        for (at, table) in tables.iter().enumerate() {
            let rows: Vec<&Shape> = shapes.iter().filter(|s| s.table == at).collect();
            if rows.is_empty() {
                return Err(rule_engine::Error(format!(
                    "no export rule writes table '{}'",
                    table.name
                )));
            }
            for spec in &table.specs {
                let set = rows.iter().any(|r| r.column(&spec.name).is_some());
                if !set && spec.name != "id" && !envelope.contains(&spec.name) {
                    envelope.push(spec.name.clone());
                }
            }
        }
        let id_prefix = section.id_prefix;
        for name in &id_prefix {
            if !envelope.contains(name) {
                envelope.push(name.clone());
            }
        }
        Ok(Self {
            tables,
            shapes,
            id_prefix,
            envelope,
            batch_bytes: orbit_arrow::BATCH_BYTES,
        })
    }
}

pub fn export(
    engine: &Engine,
    state: &State,
    report: &Report,
    tables: &Tables,
    envelope: &Envelope,
    scope: &Scope,
) -> Result<Vec<(String, RecordBatch)>, Error> {
    envelope.check(tables)?;
    let parts = state.parts(engine.symbols.input_set().index());
    let trees = Trees::Sets(&parts, u64::MAX);
    Sink {
        engine,
        trees,
        tables,
        envelope,
    }
    .write(scope, &report.rows)
}

/// The directories that hold `paths`, and the edges between them.
pub fn export_directories(
    paths: &[&str],
    ontology: &Ontology,
    envelope: &Envelope,
) -> Result<Vec<(String, RecordBatch)>, Error> {
    let none = FxHashSet::default();
    let scope = Scope {
        include_directories: true,
        owns_file: &|_| false,
        only: Some(&none),
    };
    let tables = |engine: &Engine| Tables::load(engine, ontology, &ExportConfig::default());
    export_unparsed(tables, envelope, &scope, |engine, session| {
        session.trees = paths
            .iter()
            .map(|path| crate::driver::stub(&engine.symbols, path, 0, ""))
            .collect();
    })
}

/// Exports the trees `fill` puts in an empty state through the project
/// phases alone, for input no language family indexes.
pub(crate) fn export_unparsed(
    tables: impl FnOnce(&Engine) -> Result<Tables, rule_engine::Error>,
    envelope: &Envelope,
    scope: &Scope,
    fill: impl FnOnce(&Engine, &mut Session<Reindexing>),
) -> Result<Vec<(String, RecordBatch)>, Error> {
    let engine =
        crate::CodeGraph::engine(crate::language::SupportLang::Markdown.group()).build()?;
    let tables = tables(&engine)?;
    let mut session = Session::default().diff(&[]);
    fill(&engine, &mut session);
    let mut report = Report::default();
    let sets = crate::driver::finish(
        &engine,
        &mut session,
        &[],
        &Sentinel::disabled(),
        &mut report,
    )?;
    let state = State {
        session: session.indexed(),
        sets,
        ..State::default()
    };
    export(&engine, &state, &report, &tables, envelope, scope)
}

struct Sink<'a> {
    engine: &'a Engine,
    trees: Trees<'a>,
    tables: &'a Tables,
    envelope: &'a Envelope<'a>,
}

/// A row's id, its table, and whether it is written.
type Ids = FxHashMap<Loc, (i64, usize, bool)>;

impl Sink<'_> {
    fn text(&self, value: Option<Val>) -> Cow<'_, str> {
        let lang = &self.engine.symbols;
        if let Some(Val::List(id)) = value {
            let items: Vec<Cow<'_, str>> = lang
                .lists
                .get(id)
                .iter()
                .map(|&v| self.text(Some(v)))
                .collect();
            return Cow::Owned(items.join(","));
        }
        Cow::Borrowed(match value {
            Some(Val::Sym(s)) => lang.syms.resolve(s),
            Some(Val::Node(l) | Val::Type(l)) => {
                lang.syms.resolve(self.trees.get(l.ti).sym_of(l.node, lang))
            }
            Some(Val::Kind(k)) => lang.kind_name(k),
            Some(Val::Bool(true)) => "true",
            Some(Val::Bool(false)) => "false",
            Some(Val::Opaque | Val::List(_)) | None => "",
        })
    }

    fn write(&self, scope: &Scope, rows: &[Row]) -> Result<Vec<(String, RecordBatch)>, Error> {
        let tables = &self.tables.tables;
        let mut builders = tables
            .iter()
            .map(|t| BatchBuilder::new(&t.specs, 0))
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::new();
        let (entities, edges): (Vec<&Row>, Vec<&Row>) = rows
            .iter()
            .partition(|r| self.tables.shapes[r.shape.index()].id.is_some());
        let mut ids = Ids::default();
        for row in entities {
            let shape = &self.tables.shapes[row.shape.index()];
            let at = shape.table;
            let (seed, parts) = shape.id.as_ref().expect("entity rows have ids");
            let parts: Vec<String> = parts
                .iter()
                .map(|&i| self.text(row.values[i]).into_owned())
                .collect();
            let id = self.envelope.id(&self.tables.id_prefix, seed, &parts);
            let label = &self.trees.get(row.at.ti).label;
            let written = scope.writes(&tables[at].entity, row.at.ti, label);
            ids.insert(row.at, (id, at, written));
            if written {
                self.row(&mut builders[at], &tables[at], shape, row, Some(id), &ids)?;
                if let Some(batch) = builders[at].take_if_over(self.tables.batch_bytes)? {
                    out.push((tables[at].name.clone(), batch));
                }
            }
        }
        for row in edges {
            let shape = &self.tables.shapes[row.shape.index()];
            let at = shape.table;
            let Some(nodes) = self.endpoints(&tables[at], shape, row, &ids) else {
                continue;
            };
            let written = match shape.follows {
                Some(column) => nodes
                    .iter()
                    .find(|(c, _)| *c == column)
                    .is_some_and(|(_, loc)| ids[loc].2),
                None => scope
                    .only
                    .is_none_or(|only| nodes.iter().any(|(_, loc)| only.contains(&loc.ti))),
            };
            if !written {
                continue;
            }
            self.row(&mut builders[at], &tables[at], shape, row, None, &ids)?;
            if let Some(batch) = builders[at].take_if_over(self.tables.batch_bytes)? {
                out.push((tables[at].name.clone(), batch));
            }
        }
        for (table, builder) in tables.iter().zip(builders) {
            out.push((table.name.clone(), builder.finish()?));
        }
        Ok(out)
    }

    /// The nodes an edge row's integer columns stand for, when each has a
    /// row of the expected table.
    fn endpoints(
        &self,
        table: &Table,
        shape: &Shape,
        row: &Row,
        ids: &Ids,
    ) -> Option<Vec<(usize, Loc)>> {
        let mut nodes = Vec::new();
        for &(i, ref name) in &shape.columns {
            let int = table
                .specs
                .iter()
                .any(|s| s.name == *name && s.col_type == ColumnType::Int);
            if !int {
                continue;
            }
            let loc = row.values[i].and_then(|v| v.loc())?;
            let &(_, at, _) = ids.get(&loc)?;
            let expected = shape.expect.iter().find(|(c, _)| *c == i);
            if expected.is_some_and(|(_, want)| self.tables.tables[at].name != *want) {
                return None;
            }
            nodes.push((i, loc));
        }
        Some(nodes)
    }

    fn row(
        &self,
        b: &mut BatchBuilder,
        table: &Table,
        shape: &Shape,
        row: &Row,
        id: Option<i64>,
        ids: &Ids,
    ) -> Result<(), Error> {
        for spec in &table.specs {
            let column = shape.column(&spec.name);
            let text;
            let value = match (self.envelope.get(&spec.name), column) {
                (Some(value), _) => value,
                (None, Some(i)) => match (spec.col_type, row.values[i]) {
                    (ColumnType::Int, Some(Val::Node(loc))) => Scalar::Int(ids[&loc].0),
                    (ColumnType::Int | ColumnType::TimestampMicros, value) => {
                        let found = self.text(value);
                        Scalar::Int(found.parse().map_err(|_| {
                            rule_engine::Error(format!(
                                "export column {}.{} is not a number: {found:?}",
                                table.name, spec.name
                            ))
                        })?)
                    }
                    (ColumnType::Bool, value) => Scalar::Bool(self.text(value) == "true"),
                    (_, value) => {
                        text = self.text(value);
                        Scalar::Str(&text)
                    }
                },
                (None, None) if spec.name == "id" => Scalar::Int(id.unwrap_or_default()),
                (None, None) => {
                    return Err(rule_engine::Error(format!(
                        "export column {}.{} has no value",
                        table.name, spec.name
                    ))
                    .into());
                }
            };
            value.write(b, &spec.name, spec.col_type)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn python() -> Engine {
        crate::CodeGraph::engine(crate::language::SupportLang::Python.group())
            .build()
            .expect("python rules load")
    }

    #[test]
    fn a_missing_envelope_value_is_a_named_error() {
        let ontology = Ontology::load_embedded().expect("embedded ontology");
        let tables = Tables::load(&python(), &ontology, &ExportConfig::default())
            .expect("export rules load");
        let envelope = Envelope::new([("project_id", Scalar::Int(1))]);
        let message = envelope.check(&tables).unwrap_err().to_string();
        assert!(message.contains("'branch'"), "{message}");
        assert!(message.contains("[\"project_id\"]"), "{message}");
    }

    #[test]
    fn export_rules_agree_with_the_ontology() {
        let ontology = Ontology::load_embedded().expect("embedded ontology");
        let tables = Tables::load(&python(), &ontology, &ExportConfig::default())
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(tables.tables.len(), ontology.local_entity_names().len() + 1);
    }
}
