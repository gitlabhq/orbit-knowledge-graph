use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use arrow::compute::{cast, concat_batches, take, take_record_batch};
use arrow::datatypes::{DataType, Int64Type, Schema};
use arrow::error::ArrowError;
use arrow::row::{RowConverter, Rows, SortField};
use ontology::constants::{DELETED_COLUMN, VERSION_COLUMN};

use crate::clickhouse::{ClickHouseWriter, WriteReport};
use crate::durability::WriteDurability;
use crate::handler::HandlerError;

const ORIGIN: [&str; 3] = ["source_table", "origin_id", "origin_sub_id"];
const ENDPOINTS: [&str; 6] = [
    "traversal_path",
    "relationship_kind",
    "source_id",
    "target_id",
    "source_kind",
    "target_kind",
];

pub(super) async fn write(
    writer: &ClickHouseWriter,
    table: &str,
    batches: Vec<RecordBatch>,
    durability: Option<WriteDurability>,
    replace_existing: bool,
) -> Result<WriteReport, HandlerError> {
    let Some(schema) = batches.first().map(RecordBatch::schema) else {
        return Ok(writer.write(table, batches, durability).await?);
    };
    if schema.index_of(ORIGIN[1]).is_err() {
        return Ok(writer.write(table, batches, durability).await?);
    }
    let rows = concat_batches(&schema, &batches).map_err(arrow_error)?;
    let origins = row_keys(&rows, &ORIGIN)?;
    let versions = int64(&rows, VERSION_COLUMN)?;
    let dead = rows
        .column_by_name(DELETED_COLUMN)
        .map(|column| column.as_boolean().clone())
        .ok_or_else(|| missing(DELETED_COLUMN))?;
    let mut latest: HashMap<&[u8], usize> = HashMap::new();
    for row in 0..rows.num_rows() {
        let current = latest.entry(origins.row(row).data()).or_insert(row);
        if versions.value(row) >= versions.value(*current) {
            *current = row;
        }
    }
    let tombstones = match replace_existing {
        true => tombstones(writer, table, &rows, &latest, &dead).await?,
        false => Vec::new(),
    };
    let mut live: Vec<u32> = latest
        .into_values()
        .filter(|row| !dead.value(*row))
        .map(|row| row as u32)
        .collect();
    live.sort_unstable();
    let live = take_record_batch(&rows, &UInt32Array::from(live)).map_err(arrow_error)?;
    let mut report = writer.write(table, tombstones, durability).await?;
    let written = writer.write(table, vec![live], durability).await?;
    report.rows += written.rows;
    report.bytes += written.bytes;
    Ok(report)
}

async fn tombstones(
    writer: &ClickHouseWriter,
    table: &str,
    rows: &RecordBatch,
    latest: &HashMap<&[u8], usize>,
    dead: &BooleanArray,
) -> Result<Vec<RecordBatch>, HandlerError> {
    let schema = rows.schema();
    let carried = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| ![VERSION_COLUMN, DELETED_COLUMN].contains(&field.name().as_str()))
            .cloned()
            .collect::<Vec<_>>(),
    ));
    let source_tables = string(rows, ORIGIN[0])?;
    let kinds = string(rows, "relationship_kind")?;
    let (ids, sub_ids) = (int64(rows, ORIGIN[1])?, int64(rows, ORIGIN[2])?);
    let tuples: Vec<String> = latest
        .values()
        .map(|&row| {
            format!(
                "({}, {}, {}, {})",
                quote(source_tables.value(row)),
                ids.value(row),
                sub_ids.value(row),
                quote(kinds.value(row)),
            )
        })
        .collect();
    let names: Vec<&str> = carried
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    let sql = format!(
        "SELECT {} FROM {table} FINAL WHERE ({}, relationship_kind) IN ({}) AND NOT {DELETED_COLUMN}",
        names.join(", "),
        ORIGIN.join(", "),
        tuples.join(", "),
    );
    let read = writer.read(&sql).await?;
    if read.iter().all(|batch| batch.num_rows() == 0) {
        return Ok(Vec::new());
    }
    let read = concat_batches(&read[0].schema(), &read).map_err(arrow_error)?;
    let current = RecordBatch::try_new(
        Arc::clone(&carried),
        carried
            .fields()
            .iter()
            .map(|field| cast(column(&read, field.name())?, field.data_type()).map_err(arrow_error))
            .collect::<Result<_, _>>()?,
    )
    .map_err(arrow_error)?;
    let (current_origins, current_endpoints) = (
        row_keys(&current, &ORIGIN)?,
        row_keys(&current, &ENDPOINTS)?,
    );
    let endpoints = row_keys(rows, &ENDPOINTS)?;
    let (mut old, mut new) = (Vec::new(), Vec::new());
    for row in 0..current.num_rows() {
        let Some(&next) = latest.get(current_origins.row(row).data()) else {
            continue;
        };
        if dead.value(next) || endpoints.row(next).data() != current_endpoints.row(row).data() {
            old.push(row as u32);
            new.push(next as u32);
        }
    }
    if old.is_empty() {
        return Ok(Vec::new());
    }
    let (old, new) = (UInt32Array::from(old), UInt32Array::from(new));
    let columns = schema
        .fields()
        .iter()
        .map(|field| match field.name().as_str() {
            VERSION_COLUMN => {
                before(&take(column(rows, VERSION_COLUMN)?, &new, None).map_err(arrow_error)?)
            }
            DELETED_COLUMN => Ok(Arc::new(BooleanArray::from(vec![true; old.len()])) as ArrayRef),
            name => take(column(&current, name)?, &old, None).map_err(arrow_error),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(vec![
        RecordBatch::try_new(schema, columns).map_err(arrow_error)?,
    ])
}

fn row_keys(batch: &RecordBatch, names: &[&str]) -> Result<Rows, HandlerError> {
    let columns = names
        .iter()
        .map(|name| column(batch, name).map(Arc::clone))
        .collect::<Result<Vec<_>, _>>()?;
    let converter = RowConverter::new(
        columns
            .iter()
            .map(|column| SortField::new(column.data_type().clone()))
            .collect(),
    )
    .map_err(arrow_error)?;
    converter.convert_columns(&columns).map_err(arrow_error)
}

fn before(versions: &ArrayRef) -> Result<ArrayRef, HandlerError> {
    let earlier: Int64Array = int64_array(versions)?.unary(|version| version - 1);
    cast(&earlier, versions.data_type()).map_err(arrow_error)
}

fn string(batch: &RecordBatch, name: &str) -> Result<StringArray, HandlerError> {
    let values = cast(column(batch, name)?, &DataType::Utf8).map_err(arrow_error)?;
    Ok(values.as_string::<i32>().clone())
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn int64(batch: &RecordBatch, name: &str) -> Result<Int64Array, HandlerError> {
    int64_array(column(batch, name)?)
}

fn int64_array(values: &ArrayRef) -> Result<Int64Array, HandlerError> {
    let values = cast(values, &DataType::Int64).map_err(arrow_error)?;
    Ok(values.as_primitive::<Int64Type>().clone())
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef, HandlerError> {
    batch.column_by_name(name).ok_or_else(|| missing(name))
}

fn missing(name: &str) -> HandlerError {
    HandlerError::Processing(format!("edge batch has no {name} column"))
}

fn arrow_error(error: ArrowError) -> HandlerError {
    HandlerError::Processing(format!("edge tombstones: {error}"))
}
