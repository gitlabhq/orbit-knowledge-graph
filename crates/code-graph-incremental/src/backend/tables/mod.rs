use std::borrow::Cow;
use std::hash::{Hash, Hasher};

use arrow::record_batch::RecordBatch;
use ontology::{DataType, Ontology};
use orbit_arrow::{BatchBuilder, ColumnSpec, ColumnType};
use rustc_hash::{FxHashMap, FxHashSet, FxHasher};

use crate::driver::Report;
use crate::error::Error;
use tree_vm::Engine;
use tree_vm::Fingerprint;
use tree_vm::Function;
use tree_vm::Meter;
use tree_vm::Session;
use tree_vm::Val;
use tree_vm::ext::Loc;
use tree_vm::ext::function;
use tree_vm::ext::{Content, Input};
use tree_vm::ext::{Cx, Module, Row, Vals};

pub struct Rows;

impl Module for Rows {
    const NAME: &'static str = "tables";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

static FUNCTIONS: &[Function<Rows>] = &[
    function!(reads [tree], writes [out], cache off, "row", [shape, set, rest], |cx, a| {
        write_rows(cx, a);
        Vals::new()
    }),
];

fn write_rows(cx: &mut Cx<'_, '_, Rows>, a: &[Vals]) {
    let Some(at) = a[1].first().and_then(|v| v.loc()) else {
        return;
    };
    let Some(&Val::Int(shape)) = a[0].first() else {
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
        cx.emit(Row::new(shape, at, values));
    }
}

#[derive(Clone, Default)]
pub struct ExportConfig {
    pub schemas: std::collections::HashMap<String, Vec<ColumnSpec>>,
}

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
                return Err(tree_vm::Error::new(
                    "missing_envelope_value",
                    format!(
                        "export refers to envelope value '{name}' but the caller gave {given:?}"
                    ),
                )
                .into());
            }
        }
        Ok(())
    }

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

pub struct Scope<'a> {
    pub include_directories: bool,
    pub owns_file: &'a dyn Fn(&str) -> bool,
    pub only: Option<&'a FxHashSet<String>>,
}

impl Scope<'_> {
    pub fn all() -> Scope<'static> {
        Scope {
            include_directories: true,
            owns_file: &|_| true,
            only: None,
        }
    }

    fn writes(&self, entity: &str, label: &str) -> bool {
        let in_only = self.only.is_none_or(|only| only.contains(label));
        match entity {
            "Directory" => self.include_directories,
            "File" => (self.owns_file)(label) && in_only,
            _ => in_only,
        }
    }
}

const SECTION: &str = include_str!("../../../config/tables.yaml");

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    id_prefix: Vec<String>,
    shapes: std::collections::BTreeMap<String, ShapeSpec>,
}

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
    ) -> Result<Self, tree_vm::Error> {
        let find = |what: &str| {
            values.iter().position(|v| v == what).ok_or_else(|| {
                tree_vm::Error::new(
                    "unknown_shape_value",
                    format!("row shape {name}: no value {what}"),
                )
            })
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
                .collect::<Result<_, tree_vm::Error>>()?,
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

fn check_schema(mapped: &[ColumnSpec], schema: &[ColumnSpec]) -> Result<(), tree_vm::Error> {
    let names: FxHashSet<_> = schema.iter().map(|spec| &spec.name).collect();
    if names.len() != schema.len() {
        return Err(tree_vm::Error::new(
            "duplicate_export_column",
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
            return Err(tree_vm::Error::new(
                "incompatible_export_column",
                format!("incompatible export schema column '{}'", column.name),
            ));
        }
    }
    Ok(())
}

fn check_shape(table: &Table, shape: &Shape) -> Result<(), tree_vm::Error> {
    let has_id = table.specs.iter().any(|s| s.name == "id");
    if has_id != shape.id.is_some() {
        let need = if has_id { "need" } else { "take no" };
        return Err(tree_vm::Error::new(
            "export_needs_id",
            format!("export rows of '{}' {need} an id", table.name),
        ));
    }
    if let Some((_, name)) = shape
        .columns
        .iter()
        .find(|(_, c)| !table.specs.iter().any(|s| s.name == *c))
    {
        return Err(tree_vm::Error::new(
            "unknown_export_column",
            format!(
                "export rows of '{}' set unknown column '{name}'",
                table.name
            ),
        ));
    }
    Ok(())
}

impl Tables {
    pub fn load(
        engine: &Engine,
        ontology: &Ontology,
        config: &ExportConfig,
    ) -> Result<Self, tree_vm::Error> {
        let mut tables = Vec::new();
        for name in ontology.local_entity_names() {
            let table = ontology
                .get_node(name)
                .ok_or_else(|| {
                    tree_vm::Error::new(
                        "unknown_ontology_node",
                        format!("ontology has no node '{name}'"),
                    )
                })?
                .destination_table
                .clone();
            let specs = ontology
                .local_entity_fields(name)
                .ok_or_else(|| {
                    tree_vm::Error::new(
                        "not_local_entity",
                        format!("'{name}' is not a local entity"),
                    )
                })?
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
                .ok_or_else(|| {
                    tree_vm::Error::new(
                        "no_local_edge_table",
                        "ontology has no local edge table".to_string(),
                    )
                })?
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
            .map_err(|e| tree_vm::Error::new("yaml", format!("config/tables.yaml: {e}")))?;
        let index = |name: &str| {
            tables.iter().position(|t| t.name == name).ok_or_else(|| {
                tree_vm::Error::new(
                    "unknown_export_table",
                    format!("export rule names unknown table '{name}'"),
                )
            })
        };
        let rows = engine.row_shapes();
        if let Some(extra) = section
            .shapes
            .keys()
            .find(|name| !rows.iter().any(|r| r.name == **name))
        {
            return Err(tree_vm::Error::new(
                "unknown_row_shape",
                format!("config/tables.yaml: no row shape {extra}"),
            ));
        }
        let shapes = rows
            .iter()
            .map(|row| {
                let spec = section.shapes.get(&row.name).ok_or_else(|| {
                    tree_vm::Error::new(
                        "row_shape_fills_nothing",
                        format!("row shape {} fills no table", row.name),
                    )
                })?;
                let shape = Shape::new(&row.name, &row.values, spec, index(&spec.table)?)?;
                check_shape(&tables[shape.table], &shape)?;
                for (_, table) in &shape.expect {
                    index(table)?;
                }
                Ok(shape)
            })
            .collect::<Result<Vec<_>, tree_vm::Error>>()?;
        let mut envelope: Vec<String> = Vec::new();
        for (at, table) in tables.iter().enumerate() {
            let rows: Vec<&Shape> = shapes.iter().filter(|s| s.table == at).collect();
            if rows.is_empty() {
                return Err(tree_vm::Error::new(
                    "table_without_rule",
                    format!("no export rule writes table '{}'", table.name),
                ));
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
    session: &Session,
    report: &Report,
    tables: &Tables,
    envelope: &Envelope,
    scope: &Scope,
) -> Result<Vec<(String, RecordBatch)>, Error> {
    envelope.check(tables)?;
    Sink {
        engine,
        session,
        tables,
        envelope,
    }
    .write(scope, &report.rows)
}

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
    let inputs: Vec<Input<'_>> = paths
        .iter()
        .map(|path| Input {
            name: path,
            grammar: None,
            print: Fingerprint::of(b""),
            bytes: 0,
            content: Content::Skipped(""),
        })
        .collect();
    let engine = crate::engine(&["markdown"]).build()?;
    let tables = tables(&engine)?;
    let (session, report) =
        engine.run(Session::default(), &inputs, &|_: &str| None, &Meter::none())?;
    export(&engine, &session, &report, &tables, envelope, &scope)
}

struct Sink<'a> {
    engine: &'a Engine,
    session: &'a Session,
    tables: &'a Tables,
    envelope: &'a Envelope<'a>,
}

type Ids = FxHashMap<Loc, (i64, usize, bool)>;

impl Sink<'_> {
    fn text(&self, value: Option<Val>) -> Cow<'_, str> {
        let lang = self.engine.vocab();
        Cow::Borrowed(match value {
            Some(Val::Int(n)) => return Cow::Owned(n.to_string()),
            Some(Val::Sym(s)) => lang.text(s),
            Some(Val::Node(l) | Val::Type(l)) => self.session.resolve(l).text(lang),
            Some(Val::Kind(k)) => lang.kind_name(k),
            Some(Val::Bool(true)) => "true",
            Some(Val::Bool(false)) => "false",
            Some(Val::Opaque) | None => "",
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
            .partition(|r| self.tables.shapes[r.shape()].id.is_some());
        let mut ids = Ids::default();
        let label = |row: &Row| self.session.resolve(row.at).name();
        let directory = |row: &Row| {
            let table = self.tables.shapes[row.shape()].table;
            tables[table].entity == "Directory"
        };
        // Every project tree holds every directory; one tree's rows stand for them all.
        let directories = (entities.iter())
            .filter(|r| directory(r))
            .map(|r| label(r))
            .min();
        for row in entities {
            let shape = &self.tables.shapes[row.shape()];
            let at = shape.table;
            let (seed, parts) = shape.id.as_ref().expect("entity rows have ids");
            let parts: Vec<String> = parts
                .iter()
                .map(|&i| self.text(row.values[i]).into_owned())
                .collect();
            let id = self.envelope.id(&self.tables.id_prefix, seed, &parts);
            let label = label(row);
            let written = scope.writes(&tables[at].entity, label)
                && (!directory(row) || Some(label) == directories);
            ids.insert(row.at, (id, at, written));
            if written {
                self.row(&mut builders[at], &tables[at], shape, row, Some(id), &ids)?;
                if let Some(batch) = builders[at].take_if_over(self.tables.batch_bytes)? {
                    out.push((tables[at].name.clone(), batch));
                }
            }
        }
        let mut seen = FxHashSet::default();
        for row in edges {
            let shape = &self.tables.shapes[row.shape()];
            let at = shape.table;
            let Some(nodes) = self.endpoints(&tables[at], shape, row, &ids) else {
                continue;
            };
            let content: Vec<_> = (tables[at].specs.iter())
                .map(|spec| {
                    let value = shape.column(&spec.name).and_then(|i| row.values[i]);
                    match value {
                        Some(Val::Node(loc)) => (Some(ids[&loc].0), None),
                        value => (None, value),
                    }
                })
                .collect();
            if !seen.insert((at, content)) {
                continue;
            }
            let written = match shape.follows {
                Some(column) => nodes
                    .iter()
                    .find(|(c, _)| *c == column)
                    .is_some_and(|(_, loc)| ids[loc].2),
                None => scope.only.is_none_or(|only| {
                    nodes
                        .iter()
                        .any(|(_, loc)| only.contains(self.session.resolve(*loc).name()))
                }),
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
                            tree_vm::Error::new(
                                "export_not_number",
                                format!(
                                    "export column {}.{} is not a number: {found:?}",
                                    table.name, spec.name
                                ),
                            )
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
                    return Err(tree_vm::Error::new(
                        "export_missing_value",
                        format!("export column {}.{} has no value", table.name, spec.name),
                    )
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
        crate::engine(&["python"])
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
