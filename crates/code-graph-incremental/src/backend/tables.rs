use std::borrow::Cow;
use std::hash::{Hash, Hasher};

use arrow::record_batch::RecordBatch;
use ontology::{DataType, Ontology};
use orbit_arrow::{BatchBuilder, ColumnSpec, ColumnType};
use rustc_hash::{FxHashMap, FxHashSet, FxHasher};
use smallvec::SmallVec;
use tree_vm_next::session::for_each_store_output;
use tree_vm_next::vm::run_pipeline;
use tree_vm_next::{Config, Fingerprint, Session, Signals, Store, TreeMeta};

use crate::error::Error;
use crate::frontend::{Content, Input, sync};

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

    fn write_at(
        self,
        builder: &mut BatchBuilder,
        col_idx: usize,
        name: &str,
        column_type: ColumnType,
    ) -> Result<(), arrow::error::ArrowError> {
        match (self, column_type) {
            (Self::Int(value), ColumnType::TimestampMicros) => {
                builder.col_at(col_idx)?.push_timestamp_micros(value)
            }
            (Self::Int(value), ColumnType::Int) => builder.col_at(col_idx)?.push_int(value),
            (Self::Bool(value), ColumnType::Bool) => builder.col_at(col_idx)?.push_bool(value),
            (Self::Str(value), ColumnType::Str | ColumnType::DictStr) => {
                builder.col_at(col_idx)?.push_str(value)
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

    fn id(prefix: &[String], seed: &str, parts: &[&str]) -> i64 {
        let mut components: smallvec::SmallVec<[&str; 8]> =
            prefix.iter().map(String::as_str).chain([seed]).collect();
        components.extend_from_slice(parts);
        let mut hasher = FxHasher::default();
        components.as_slice().hash(&mut hasher);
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

#[derive(Clone, Copy)]
enum SpecPlan {
    Field(usize),
    Endpoint(usize),
    Id,
    Missing,
}

struct Shape {
    name: String,
    fields: Vec<String>,
    field_map: FxHashMap<String, usize>,
    table: usize,
    id: Option<(String, Vec<usize>)>,
    int_cols: Vec<(usize, Option<usize>)>,
    dedup_cols: Vec<(usize, Option<usize>)>,
    spec_plan: Vec<SpecPlan>,
    follows_int: Option<usize>,
}

impl Shape {
    fn new(
        name: &str,
        values: &[String],
        spec: &ShapeSpec,
        table: usize,
        table_name: &str,
        table_specs: &[ColumnSpec],
        table_pos: &impl Fn(&str) -> Result<usize, Error>,
    ) -> Result<Self, Error> {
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
        let has_id = table_specs.iter().any(|s| s.name == "id");
        if has_id != id.is_some() {
            let need = if has_id { "need" } else { "take no" };
            return Err(Error::load(
                "export_needs_id",
                format!("export rows of '{table_name}' {need} an id"),
            ));
        }
        let columns: Vec<(usize, &str)> = values
            .iter()
            .enumerate()
            .filter(|(_, v)| !spec.keys.contains(v))
            .map(|(i, v)| (i, v.as_str()))
            .collect();
        let expect: Vec<(usize, usize)> = spec
            .expect
            .iter()
            .map(|(c, t)| Ok((find(c)?, table_pos(t)?)))
            .collect::<Result<_, Error>>()?;
        let follows = spec.follows.as_deref().map(find).transpose()?;
        let mut int_cols = Vec::new();
        let mut dedup_cols = Vec::with_capacity(columns.len());
        for &(i, col_name) in &columns {
            let col_spec = table_specs
                .iter()
                .find(|s| s.name == col_name)
                .ok_or_else(|| {
                    Error::load(
                        "unknown_export_column",
                        format!("export rows of '{table_name}' set unknown column '{col_name}'"),
                    )
                })?;
            if col_spec.col_type == ColumnType::Int {
                let pos = int_cols.len();
                let want = expect.iter().find(|&&(c, _)| c == i).map(|&(_, t)| t);
                int_cols.push((i, want));
                dedup_cols.push((i, Some(pos)));
            } else {
                dedup_cols.push((i, None));
            }
        }
        let spec_plan = table_specs
            .iter()
            .map(
                |s| match columns.iter().find(|&&(_, c)| c == s.name).map(|&(i, _)| i) {
                    Some(i) if id.is_none() && s.col_type == ColumnType::Int => {
                        let k = int_cols.iter().position(|&(c, _)| c == i).expect("int_col");
                        SpecPlan::Endpoint(k)
                    }
                    Some(i) => SpecPlan::Field(i),
                    None if s.name == "id" => SpecPlan::Id,
                    None => SpecPlan::Missing,
                },
            )
            .collect();
        let follows_int = follows.and_then(|col| int_cols.iter().position(|&(c, _)| c == col));
        Ok(Self {
            name: name.to_string(),
            field_map: values
                .iter()
                .enumerate()
                .map(|(i, v)| (v.clone(), i))
                .collect(),
            fields: values.to_vec(),
            table,
            id,
            int_cols,
            dedup_cols,
            spec_plan,
            follows_int,
        })
    }
}

struct Table {
    name: String,
    entity: String,
    dedup_node: bool,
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
                dedup_node: matches!(name, "Directory" | "File"),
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
            dedup_node: false,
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
                let tbl = table_pos(&spec.table)?;
                Shape::new(
                    name,
                    values,
                    spec,
                    tbl,
                    &tables[tbl].name,
                    &tables[tbl].specs,
                    &table_pos,
                )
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
            for (col_idx, spec) in table.specs.iter().enumerate() {
                let set = rows
                    .iter()
                    .any(|r| !matches!(r.spec_plan[col_idx], SpecPlan::Id | SpecPlan::Missing));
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

const EXPORT_CHUNK_ROWS: usize = 65_536;

pub fn export_store_each<E: From<Error>>(
    store: &Store,
    items: &[TreeMeta],
    tables: &Tables,
    envelope: &Envelope,
    scope: &Scope,
    emit: impl FnMut(&str, RecordBatch) -> Result<(), E>,
) -> Result<(), E> {
    envelope.check(tables)?;
    Exporter { tables, envelope }.export_store(scope, store, items, emit)
}

pub fn export(
    session: &Session,
    tables: &Tables,
    envelope: &Envelope,
    scope: &Scope,
) -> Result<Vec<(String, RecordBatch)>, Error> {
    let mut out = Vec::new();
    export_store_each(
        &session.store,
        &session.items,
        tables,
        envelope,
        scope,
        |name, batch| {
            out.push((name.to_owned(), batch));
            Ok::<_, Error>(())
        },
    )?;
    Ok(out)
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
    let compiled = crate::plan()?;
    let tables = Tables::load(ontology, &ExportConfig::default())?;
    let mut session = compiled.new_session(Config::default());
    sync(
        &mut session,
        compiled,
        &["markdown"],
        &inputs,
        &|_: &str| None,
        crate::frontend::SyncLimits::default(),
        &|| false,
    )?;
    run_pipeline(&compiled.plan, &mut session, &Signals::noop());
    export(&session, &tables, envelope, &scope)
}

struct Exporter<'a> {
    tables: &'a Tables,
    envelope: &'a Envelope<'a>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum RefKey {
    Loc(u32, u32),
    Hash(u128),
}

fn parse_ref(s: &str) -> RefKey {
    if let Some((a, b)) = s.split_once(':')
        && let (Ok(t), Ok(n)) = (a.parse::<u32>(), b.parse::<u32>())
    {
        return RefKey::Loc(t, n);
    }
    RefKey::Hash(twox_hash::XxHash3_128::oneshot(s.as_bytes()))
}

struct NodeRow {
    id: i64,
    table: u16,
    written: bool,
    tree: Option<Box<str>>,
}

type Ids = FxHashMap<RefKey, NodeRow>;

struct Line<'a> {
    shape: usize,
    at: &'a str,
    tree: &'a str,
    values: &'a [Option<Cow<'a, str>>],
}

fn bad_line(why: String) -> Error {
    Error::load("bad_output_line", why)
}

impl Exporter<'_> {
    fn lines<E: From<Error>>(
        &self,
        store: &Store,
        items: &[TreeMeta],
        want_id: bool,
        mut each: impl FnMut(&Line<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut err = None;
        for_each_store_output(store, items, |_, item_id, chunk| {
            let item_tree = items[item_id as usize].name.as_str();
            let (mut values, mut start) = (Vec::new(), 0);
            while err.is_none() && start < chunk.len() {
                let end =
                    memchr::memchr(b'\n', &chunk[start..]).map_or(chunk.len(), |off| start + off);
                let raw = chunk[start..end]
                    .strip_suffix(b"\r")
                    .unwrap_or(&chunk[start..end]);
                start = end + 1;
                let (shape_bytes, rest_bytes) = if let Some(after) = raw.strip_prefix(b"shape=")
                    && let Some(tab) = memchr::memchr(b'\t', after)
                {
                    (&after[..tab], &after[tab + 1..])
                } else {
                    let name = raw
                        .split(|&b| b == b'\t')
                        .find_map(|f| f.strip_prefix(b"shape="))
                        .unwrap_or(b"");
                    (name, raw)
                };
                let Some(shape) = self
                    .tables
                    .shapes
                    .iter()
                    .position(|s| s.name.as_bytes() == shape_bytes)
                else {
                    err = Some(
                        bad_line(format!(
                            "no line format {}: {:?}",
                            String::from_utf8_lossy(shape_bytes),
                            String::from_utf8_lossy(raw)
                        ))
                        .into(),
                    );
                    continue;
                };
                if self.tables.shapes[shape].id.is_some() != want_id {
                    continue;
                }
                match std::str::from_utf8(rest_bytes)
                    .map_err(|e| bad_line(e.to_string()))
                    .and_then(|rest| {
                        self.parse_fields(shape, rest, item_tree, want_id, &mut values)
                    }) {
                    Ok(Some((at, tree))) => {
                        let line = Line {
                            shape,
                            at,
                            tree,
                            values: &values,
                        };
                        err = each(&line).err();
                    }
                    Ok(None) => {}
                    Err(e) => err = Some(e.into()),
                }
                values.clear();
            }
            Ok(())
        })
        .map_err(Error::from)?;
        err.map_or(Ok(()), Err)
    }

    fn parse_fields<'l>(
        &self,
        shape: usize,
        rest: &'l str,
        item_tree: &'l str,
        want_id: bool,
        values: &mut Vec<Option<Cow<'l, str>>>,
    ) -> Result<Option<(&'l str, &'l str)>, Error> {
        let format = &self.tables.shapes[shape];
        values.clear();
        values.resize(format.fields.len(), None);
        let (mut at, mut tree, mut hint) = (None, None, 0);
        for field in rest.split('\t') {
            let (key, value) = field.split_once('=').unwrap_or((field, ""));
            match key {
                "shape" => {}
                "ref" => _ = at.get_or_insert(value),
                "tree" => _ = tree.get_or_insert(value),
                _ => {
                    let slot = if format.fields.get(hint).is_some_and(|f| f == key) {
                        hint
                    } else {
                        *format.field_map.get(key).ok_or_else(|| {
                            bad_line(format!("line format {} has no field {key}", format.name))
                        })?
                    };
                    hint = slot + 1;
                    values[slot].get_or_insert_with(|| unescape(value));
                }
            }
        }
        if want_id && at.is_none_or(str::is_empty) {
            return Ok(None);
        }
        Ok(Some((at.unwrap_or(""), tree.unwrap_or(item_tree))))
    }

    fn export_store<E: From<Error>>(
        &self,
        scope: &Scope,
        store: &Store,
        items: &[TreeMeta],
        mut emit: impl FnMut(&str, RecordBatch) -> Result<(), E>,
    ) -> Result<(), E> {
        let tables = &self.tables.tables;
        let shapes = &self.tables.shapes;
        let id_prefix: Vec<String> = self
            .tables
            .id_prefix
            .iter()
            .filter_map(|n| self.envelope.get(n))
            .map(|v| v.text().into_owned())
            .collect();
        let table_envs: Vec<Vec<Option<Scalar<'_>>>> = tables
            .iter()
            .map(|t| t.specs.iter().map(|s| self.envelope.get(&s.name)).collect())
            .collect();
        let mut builders = tables
            .iter()
            .map(|t| BatchBuilder::new(&t.specs, 0).map(Some))
            .collect::<Result<Vec<_>, _>>()
            .map_err(Error::from)?;
        let mut counts = vec![0usize; tables.len()];
        let flush = |at: usize,
                     builders: &mut [Option<BatchBuilder>],
                     counts: &mut [usize],
                     emit: &mut dyn FnMut(&str, RecordBatch) -> Result<(), E>|
         -> Result<(), E> {
            counts[at] += 1;
            let lim = if counts[at] >= EXPORT_CHUNK_ROWS {
                0
            } else {
                self.tables.batch_bytes
            };
            if let Some(batch) = builders[at]
                .as_mut()
                .expect("builder")
                .take_if_over(lim)
                .map_err(Error::from)?
            {
                counts[at] = 0;
                emit(&tables[at].name, batch)?;
            }
            Ok(())
        };
        let keep_tree = scope.only.is_some();
        let mut ids = Ids::default();
        let mut seen_nodes = FxHashSet::default();
        self.lines(store, items, true, |line| -> Result<(), E> {
            let shape = &shapes[line.shape];
            let Some((seed, parts)) = &shape.id else {
                return Ok(());
            };
            let at = shape.table;
            let table = &tables[at];
            let part_strs: SmallVec<[&str; 4]> = parts
                .iter()
                .map(|&i| line.values[i].as_deref().unwrap_or_default())
                .collect();
            let id = Envelope::id(&id_prefix, seed, &part_strs);
            let written = scope.writes(&table.entity, line.tree)
                && (!table.dedup_node || seen_nodes.insert(id));
            ids.insert(
                parse_ref(line.at),
                NodeRow {
                    id,
                    table: at as u16,
                    written,
                    tree: keep_tree.then(|| Box::<str>::from(line.tree)),
                },
            );
            if written {
                self.row(
                    builders[at].as_mut().expect("builder"),
                    table,
                    &table_envs[at],
                    shape,
                    line.values,
                    Some(id),
                    &[],
                )?;
                flush(at, &mut builders, &mut counts, &mut emit)?;
            }
            Ok(())
        })?;
        drop(seen_nodes);
        for (at, table) in tables.iter().enumerate() {
            if !table.entity.is_empty()
                && let Some(builder) = builders[at].take()
            {
                emit(&table.name, builder.finish().map_err(Error::from)?)?;
            }
        }
        let mut seen: FxHashSet<u128> = FxHashSet::default();
        let mut hash_buf: Vec<u8> = Vec::with_capacity(128);
        self.lines(store, items, false, |line| -> Result<(), E> {
            let shape = &shapes[line.shape];
            let at = shape.table;
            let mut endpoints: SmallVec<[i64; 2]> = SmallVec::with_capacity(shape.int_cols.len());
            let mut written = shape.follows_int.is_none() && scope.only.is_none();
            for (pos, &(field_idx, expected_table)) in shape.int_cols.iter().enumerate() {
                let Some(node) = line.values[field_idx]
                    .as_deref()
                    .and_then(|v| ids.get(&parse_ref(v)))
                else {
                    return Ok(());
                };
                if expected_table.is_some_and(|want| usize::from(node.table) != want) {
                    return Ok(());
                }
                if shape.follows_int == Some(pos) {
                    written = node.written;
                } else if shape.follows_int.is_none()
                    && scope
                        .only
                        .is_some_and(|only| node.tree.as_deref().is_some_and(|t| only.contains(t)))
                {
                    written = true;
                }
                endpoints.push(node.id);
            }
            hash_buf.clear();
            hash_buf.extend_from_slice(&(at as u64).to_le_bytes());
            for &(field_idx, int_pos) in &shape.dedup_cols {
                match int_pos {
                    Some(k) => {
                        hash_buf.push(1);
                        hash_buf.extend_from_slice(&endpoints[k].to_le_bytes());
                    }
                    None => {
                        let v = line.values[field_idx].as_deref().unwrap_or_default();
                        hash_buf.push(2);
                        hash_buf.extend_from_slice(&(v.len() as u64).to_le_bytes());
                        hash_buf.extend_from_slice(v.as_bytes());
                    }
                }
            }
            if !seen.insert(twox_hash::XxHash3_128::oneshot(&hash_buf)) {
                return Ok(());
            }
            if written {
                self.row(
                    builders[at].as_mut().expect("builder"),
                    &tables[at],
                    &table_envs[at],
                    shape,
                    line.values,
                    None,
                    &endpoints,
                )?;
                flush(at, &mut builders, &mut counts, &mut emit)?;
            }
            Ok(())
        })?;
        for (table, builder) in tables.iter().zip(builders) {
            if let Some(builder) = builder {
                emit(&table.name, builder.finish().map_err(Error::from)?)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn row(
        &self,
        b: &mut BatchBuilder,
        table: &Table,
        table_env: &[Option<Scalar<'_>>],
        shape: &Shape,
        values: &[Option<Cow<'_, str>>],
        id: Option<i64>,
        endpoints: &[i64],
    ) -> Result<(), Error> {
        for (col_idx, ((spec, &env_val), &plan)) in table
            .specs
            .iter()
            .zip(table_env)
            .zip(&shape.spec_plan)
            .enumerate()
        {
            let value = match (env_val, plan) {
                (Some(value), _) => value,
                (None, SpecPlan::Endpoint(k)) => Scalar::Int(endpoints[k]),
                (None, SpecPlan::Field(i)) => match (spec.col_type, values[i].as_deref()) {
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
                (None, SpecPlan::Id) => Scalar::Int(id.unwrap_or_default()),
                (None, SpecPlan::Missing) => {
                    return Err(Error::load(
                        "export_missing_value",
                        format!("export column {}.{} has no value", table.name, spec.name),
                    ));
                }
            };
            value.write_at(b, col_idx, &spec.name, spec.col_type)?;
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
