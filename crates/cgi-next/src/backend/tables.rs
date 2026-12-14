use std::borrow::Cow;
use std::hash::{Hash, Hasher};

use arrow::record_batch::RecordBatch;
use ontology::{DataType, Ontology};
use orbit_arrow::{BatchBuilder, ColumnSpec, ColumnType};
use rustc_hash::{FxHashMap, FxHashSet, FxHasher};
use tree_vm_next::{Fingerprint, Session, SinkReader};

use crate::driver::{Content, Input, Report};
use crate::error::Error;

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
                return Err(Error::load(
                    "missing_envelope_value",
                    format!(
                        "export refers to envelope value '{name}' but the caller gave {given:?}"
                    ),
                ));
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
    name: String,
    fields: Vec<String>,
    table: usize,
    columns: Vec<(usize, String)>,
    id: Option<(String, Vec<usize>)>,
    expect: Vec<(usize, String)>,
    follows: Option<usize>,
}

impl Shape {
    fn new(name: &str, values: &[String], spec: &ShapeSpec, table: usize) -> Result<Self, Error> {
        let find = |what: &str| {
            values.iter().position(|v| v == what).ok_or_else(|| {
                Error::load(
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
            name: name.to_string(),
            fields: values.to_vec(),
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
                .collect::<Result<_, Error>>()?,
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

fn check_schema(mapped: &[ColumnSpec], schema: &[ColumnSpec]) -> Result<(), Error> {
    let names: FxHashSet<_> = schema.iter().map(|spec| &spec.name).collect();
    if names.len() != schema.len() {
        return Err(Error::load(
            "duplicate_export_column",
            "duplicate export schema column",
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
            return Err(Error::load(
                "incompatible_export_column",
                format!("incompatible export schema column '{}'", column.name),
            ));
        }
    }
    Ok(())
}

fn check_shape(table: &Table, shape: &Shape) -> Result<(), Error> {
    let has_id = table.specs.iter().any(|s| s.name == "id");
    if has_id != shape.id.is_some() {
        let need = if has_id { "need" } else { "take no" };
        return Err(Error::load(
            "export_needs_id",
            format!("export rows of '{}' {need} an id", table.name),
        ));
    }
    if let Some((_, name)) = shape
        .columns
        .iter()
        .find(|(_, c)| !table.specs.iter().any(|s| s.name == *c))
    {
        return Err(Error::load(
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
    pub fn load(ontology: &Ontology, config: &ExportConfig) -> Result<Self, Error> {
        let mut tables = Vec::new();
        for name in ontology.local_entity_names() {
            let table = ontology
                .get_node(name)
                .ok_or_else(|| {
                    Error::load(
                        "unknown_ontology_node",
                        format!("ontology has no node '{name}'"),
                    )
                })?
                .destination_table
                .clone();
            let specs = ontology
                .local_entity_fields(name)
                .ok_or_else(|| {
                    Error::load(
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
                    Error::load("no_local_edge_table", "ontology has no local edge table")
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
        let formats = line_formats()?;
        let section_src = crate::config::source("config/tables.yaml", crate::config::TABLES);
        let section: Section = orbit_utils::yaml::from_str(section_src)
            .map_err(|e| Error::load("yaml", format!("config/tables.yaml: {e}")))?;
        let table_pos = |name: &str| {
            tables.iter().position(|t| t.name == name).ok_or_else(|| {
                Error::load(
                    "unknown_export_table",
                    format!("export rule names unknown table '{name}'"),
                )
            })
        };
        let shapes = section
            .shapes
            .iter()
            .map(|(name, spec)| {
                let values = formats.get(name.as_str()).ok_or_else(|| {
                    Error::load(
                        "no_line_format",
                        format!("rules/export.yaml defines no {name}_line"),
                    )
                })?;
                let shape = Shape::new(name, values, spec, table_pos(&spec.table)?)?;
                check_shape(&tables[shape.table], &shape)?;
                for (_, table) in &shape.expect {
                    table_pos(table)?;
                }
                Ok(shape)
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let mut envelope: Vec<String> = Vec::new();
        for (at, table) in tables.iter().enumerate() {
            let rows: Vec<&Shape> = shapes.iter().filter(|s| s.table == at).collect();
            if rows.is_empty() {
                return Err(Error::load(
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
    report: &Report,
    tables: &Tables,
    envelope: &Envelope,
    scope: &Scope,
) -> Result<Vec<(String, RecordBatch)>, Error> {
    export_reader(&report.output, tables, envelope, scope)
}

pub fn export_reader(
    reader: &SinkReader,
    tables: &Tables,
    envelope: &Envelope,
    scope: &Scope,
) -> Result<Vec<(String, RecordBatch)>, Error> {
    envelope.check(tables)?;
    Exporter { tables, envelope }.write(scope, reader)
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
    let tables = Tables::load(ontology, &ExportConfig::default())?;
    let (_, report) = engine.run(Session::default(), &inputs, &|_: &str| None, &|| false)?;
    export(&report, &tables, envelope, &scope)
}

struct Exporter<'a> {
    tables: &'a Tables,
    envelope: &'a Envelope<'a>,
}

struct NodeRow {
    id: i64,
    table: usize,
    written: bool,
    tree: String,
}

type Ids = FxHashMap<String, NodeRow>;

struct Line<'a> {
    shape: usize,
    at: &'a str,
    tree: &'a str,
    values: Vec<Option<Cow<'a, str>>>,
}

fn bad_line(why: String) -> Error {
    Error::load("bad_output_line", why)
}

impl Exporter<'_> {
    fn lines(
        &self,
        reader: &SinkReader,
        mut each: impl FnMut(Line<'_>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut inner_err: Option<Error> = None;
        let mut pending = Vec::new();
        let mut handle_line = |raw: &[u8]| -> Result<(), Error> {
            let raw = raw.strip_suffix(b"\r").unwrap_or(raw);
            let text = std::str::from_utf8(raw).map_err(|err| bad_line(err.to_string()))?;
            if let Some(parsed) = self.parse(text)? {
                each(parsed)?;
            }
            Ok(())
        };
        reader.for_each_chunk(|chunk| {
            if inner_err.is_some() || chunk.is_empty() {
                return Ok(());
            }
            let mut slice = chunk;
            if !pending.is_empty() {
                if let Some(nl) = memchr::memchr(b'\n', slice) {
                    pending.extend_from_slice(&slice[..nl]);
                    if let Err(err) = handle_line(&pending) {
                        inner_err = Some(err);
                        return Ok(());
                    }
                    pending.clear();
                    slice = &slice[nl + 1..];
                } else {
                    pending.extend_from_slice(slice);
                    return Ok(());
                }
            }
            let mut start = 0;
            for nl in memchr::memchr_iter(b'\n', slice) {
                if let Err(err) = handle_line(&slice[start..nl]) {
                    inner_err = Some(err);
                    return Ok(());
                }
                start = nl + 1;
            }
            if start < slice.len() {
                pending.extend_from_slice(&slice[start..]);
            }
            Ok(())
        })?;
        if let Some(err) = inner_err {
            return Err(err);
        }
        if !pending.is_empty() {
            handle_line(&pending)?;
        }
        Ok(())
    }

    fn parse<'l>(&self, line: &'l str) -> Result<Option<Line<'l>>, Error> {
        let fields: Vec<(&str, &str)> = line
            .split('\t')
            .map(|field| field.split_once('=').unwrap_or((field, "")))
            .collect();
        let head = |key| {
            fields
                .iter()
                .find(|(k, _)| *k == key)
                .map_or("", |(_, v)| *v)
        };
        let (name, at, tree) = (head("shape"), head("ref"), head("tree"));
        let shape = self
            .tables
            .shapes
            .iter()
            .position(|s| s.name == name)
            .ok_or_else(|| bad_line(format!("no line format {name}: {line:?}")))?;
        if at.is_empty() {
            return Ok(None);
        }
        let format = &self.tables.shapes[shape];
        let mut values: Vec<Option<Cow<'l, str>>> =
            (0..format.fields.len()).map(|_| None).collect();
        for (key, value) in fields {
            if matches!(key, "shape" | "ref" | "tree") {
                continue;
            }
            let slot = format
                .fields
                .iter()
                .position(|f| f == key)
                .ok_or_else(|| bad_line(format!("line format {name} has no field {key}")))?;
            values[slot].get_or_insert(unescape(value));
        }
        Ok(Some(Line {
            shape,
            at,
            tree,
            values,
        }))
    }

    fn write(
        &self,
        scope: &Scope,
        reader: &SinkReader,
    ) -> Result<Vec<(String, RecordBatch)>, Error> {
        let tables = &self.tables.tables;
        let shapes = &self.tables.shapes;
        let mut builders = tables
            .iter()
            .map(|t| BatchBuilder::new(&t.specs, 0))
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::new();
        let mut ids = Ids::default();
        let mut directories = FxHashSet::default();
        self.lines(reader, |line| {
            let shape = &shapes[line.shape];
            let Some((seed, parts)) = &shape.id else {
                return Ok(());
            };
            let at = shape.table;
            let parts: Vec<String> = parts
                .iter()
                .map(|&i| line.values[i].as_deref().unwrap_or_default().to_string())
                .collect();
            let id = self.envelope.id(&self.tables.id_prefix, seed, &parts);
            let written = scope.writes(&tables[at].entity, line.tree)
                && (tables[at].entity != "Directory" || directories.insert(id));
            ids.insert(
                line.at.to_string(),
                NodeRow {
                    id,
                    table: at,
                    written,
                    tree: line.tree.to_string(),
                },
            );
            if written {
                self.row(&mut builders[at], &tables[at], shape, &line, Some(id), &ids)?;
                if let Some(batch) = builders[at].take_if_over(self.tables.batch_bytes)? {
                    out.push((tables[at].name.clone(), batch));
                }
            }
            Ok(())
        })?;
        let mut seen = FxHashSet::default();
        self.lines(reader, |line| {
            let shape = &shapes[line.shape];
            if shape.id.is_some() {
                return Ok(());
            }
            let at = shape.table;
            let Some(nodes) = self.endpoints(&tables[at], shape, &line, &ids) else {
                return Ok(());
            };
            let content: Vec<String> = shape
                .columns
                .iter()
                .map(|&(i, _)| {
                    let value = line.values[i].as_deref().unwrap_or_default();
                    ids.get(value)
                        .map_or_else(|| value.to_string(), |node| node.id.to_string())
                })
                .collect();
            if !seen.insert((at, content)) {
                return Ok(());
            }
            let written = match shape.follows {
                Some(column) => nodes
                    .iter()
                    .find(|(c, _)| *c == column)
                    .is_some_and(|(_, at)| ids[*at].written),
                None => scope
                    .only
                    .is_none_or(|only| nodes.iter().any(|(_, at)| only.contains(&ids[*at].tree))),
            };
            if written {
                self.row(&mut builders[at], &tables[at], shape, &line, None, &ids)?;
                if let Some(batch) = builders[at].take_if_over(self.tables.batch_bytes)? {
                    out.push((tables[at].name.clone(), batch));
                }
            }
            Ok(())
        })?;
        for (table, builder) in tables.iter().zip(builders) {
            out.push((table.name.clone(), builder.finish()?));
        }
        Ok(out)
    }

    fn endpoints<'l>(
        &self,
        table: &Table,
        shape: &Shape,
        line: &'l Line<'_>,
        ids: &Ids,
    ) -> Option<Vec<(usize, &'l str)>> {
        let mut nodes = Vec::new();
        for &(i, ref name) in &shape.columns {
            let is_int = table
                .specs
                .iter()
                .any(|s| s.name == *name && s.col_type == ColumnType::Int);
            if !is_int {
                continue;
            }
            let at = line.values[i].as_deref()?;
            let table_idx = ids.get(at)?.table;
            let expected = shape.expect.iter().find(|(c, _)| *c == i);
            if expected.is_some_and(|(_, want)| self.tables.tables[table_idx].name != *want) {
                return None;
            }
            nodes.push((i, at));
        }
        Some(nodes)
    }

    fn row(
        &self,
        b: &mut BatchBuilder,
        table: &Table,
        shape: &Shape,
        line: &Line<'_>,
        id: Option<i64>,
        ids: &Ids,
    ) -> Result<(), Error> {
        for spec in &table.specs {
            let column = shape.column(&spec.name);
            let value = match (self.envelope.get(&spec.name), column) {
                (Some(value), _) => value,
                (None, Some(i)) => match (spec.col_type, line.values[i].as_deref()) {
                    (ColumnType::Int, Some(at)) if id.is_none() => Scalar::Int(ids[at].id),
                    (ColumnType::Int | ColumnType::TimestampMicros, value) => {
                        let found = value.unwrap_or_default();
                        Scalar::Int(found.parse().map_err(|_| {
                            Error::load(
                                "export_not_number",
                                format!(
                                    "export column {}.{} is not a number: {found:?}",
                                    table.name, spec.name
                                ),
                            )
                        })?)
                    }
                    (ColumnType::Bool, value) => Scalar::Bool(value == Some("true")),
                    (_, value) => Scalar::Str(value.unwrap_or_default()),
                },
                (None, None) if spec.name == "id" => Scalar::Int(id.unwrap_or_default()),
                (None, None) => {
                    return Err(Error::load(
                        "export_missing_value",
                        format!("export column {}.{} has no value", table.name, spec.name),
                    ));
                }
            };
            value.write(b, &spec.name, spec.col_type)?;
        }
        Ok(())
    }
}

fn unescape(field: &str) -> Cow<'_, str> {
    if !field.contains('\\') {
        return Cow::Borrowed(field);
    }
    let mut text = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        text.push(match (c, c == '\\') {
            (_, true) => match chars.next().unwrap_or('\\') {
                't' => '\t',
                'n' => '\n',
                c => c,
            },
            (c, false) => c,
        });
    }
    Cow::Owned(text)
}

fn line_formats() -> Result<FxHashMap<String, Vec<String>>, Error> {
    let (_, source) = crate::config::modules()
        .iter()
        .find(|(path, _)| path.ends_with("rules/export.yaml"))
        .ok_or_else(|| Error::load("no_export_rules", "no rules/export.yaml"))?;
    let module: ExportRules = orbit_utils::yaml::from_str(source)
        .map_err(|e| Error::load("yaml", format!("rules/export.yaml: {e}")))?;
    Ok(module
        .define
        .keys()
        .filter_map(|head| {
            let (name, params) = head.strip_suffix(')')?.split_once("_line(")?;
            let fields = params
                .split(',')
                .skip(1)
                .map(|p| p.trim().trim_start_matches('$').to_lowercase());
            Some((name.to_string(), fields.collect()))
        })
        .collect())
}

#[derive(serde::Deserialize)]
struct ExportRules {
    define: std::collections::BTreeMap<String, serde::de::IgnoredAny>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_envelope_value_is_a_named_error() {
        let ontology = Ontology::load_embedded().expect("embedded ontology");
        let tables = Tables::load(&ontology, &ExportConfig::default()).expect("export rules load");
        let envelope = Envelope::new([("project_id", Scalar::Int(1))]);
        let message = envelope.check(&tables).unwrap_err().to_string();
        assert!(message.contains("'branch'"), "{message}");
        assert!(message.contains("[\"project_id\"]"), "{message}");
    }

    #[test]
    fn export_rules_agree_with_the_ontology() {
        let ontology = Ontology::load_embedded().expect("embedded ontology");
        let tables =
            Tables::load(&ontology, &ExportConfig::default()).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(tables.tables.len(), ontology.local_entity_names().len() + 1);
    }
}
