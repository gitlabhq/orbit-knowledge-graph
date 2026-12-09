use std::collections::HashMap;

use arrow::array::{ArrayRef, AsArray, RecordBatch, UInt32Array};
use arrow::compute::{cast, concat_batches, take_record_batch};
use arrow::datatypes::{DataType, Int64Type};
use arrow::row::{RowConverter, SortField};
use ontology::constants::{DELETED_COLUMN, VERSION_COLUMN};

use crate::clickhouse::{ClickHouseWriter, WriteReport};
use crate::durability::WriteDurability;
use crate::handler::HandlerError;

const ORIGIN: [&str; 4] = [
    "source_table",
    "origin_id",
    "origin_sub_id",
    "relationship_kind",
];

const TOMBSTONE_SQL: &str = "INSERT INTO {table} ({columns}, _version, _deleted) \
     WITH new AS ( \
       SELECT tupleElement(row, 1) AS source_table, tupleElement(row, 2) AS origin_id, \
              tupleElement(row, 3) AS origin_sub_id, tupleElement(row, 4) AS relationship_kind, \
              tupleElement(row, 5) AS endpoints, tupleElement(row, 6) AS dead, tupleElement(row, 7) AS version \
       FROM (SELECT arrayJoin(arrayZip({source_tables:Array(String)}, {origin_ids:Array(Int64)}, \
         {origin_sub_ids:Array(Int64)}, {kinds:Array(String)}, \
         arrayZip({paths:Array(String)}, {source_ids:Array(Int64)}, {target_ids:Array(Int64)}, \
           {source_kinds:Array(String)}, {target_kinds:Array(String)}), \
         {dead:Array(Bool)}, {versions:Array(Int64)})) AS row) \
     ) \
     SELECT {old_columns}, fromUnixTimestamp64Micro(new.version - 1), true \
     FROM ( \
       SELECT * FROM {table} \
       WHERE (source_table, origin_id, origin_sub_id, relationship_kind) IN \
         (SELECT source_table, origin_id, origin_sub_id, relationship_kind FROM new) \
       ORDER BY source_table, origin_id, origin_sub_id, relationship_kind, _version DESC \
       LIMIT 1 BY source_table, origin_id, origin_sub_id, relationship_kind \
     ) AS old \
     INNER JOIN new USING (source_table, origin_id, origin_sub_id, relationship_kind) \
     WHERE NOT old._deleted AND (new.dead OR (old.traversal_path, old.source_id, old.target_id, \
       old.source_kind, old.target_kind) != new.endpoints)";

pub(super) async fn write(
    writer: &ClickHouseWriter,
    table: &str,
    batches: Vec<RecordBatch>,
    durability: Option<WriteDurability>,
    replace_existing: bool,
    lookup_batch_size: usize,
) -> Result<WriteReport, HandlerError> {
    let Some(schema) = batches.first().map(RecordBatch::schema) else {
        return Ok(writer.write(table, batches, durability).await?);
    };
    if schema.index_of(ORIGIN[1]).is_err() {
        return Ok(writer.write(table, batches, durability).await?);
    }
    let rows = concat_batches(&schema, &batches).map_err(arrow_error)?;
    let rows = take_record_batch(&rows, &latest_per_origin(&rows)?).map_err(arrow_error)?;
    let dead = rows
        .column_by_name(DELETED_COLUMN)
        .ok_or_else(|| arrow_error(DELETED_COLUMN))?
        .as_boolean()
        .clone();
    if replace_existing {
        let columns: Vec<&str> = schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .filter(|name| ![VERSION_COLUMN, DELETED_COLUMN].contains(name))
            .collect();
        let old: Vec<String> = columns.iter().map(|name| format!("old.{name}")).collect();
        let sql = TOMBSTONE_SQL
            .replace("{table}", table)
            .replace("{columns}", &columns.join(", "))
            .replace("{old_columns}", &old.join(", "));
        for offset in (0..rows.num_rows()).step_by(lookup_batch_size) {
            let chunk = rows.slice(offset, lookup_batch_size.min(rows.num_rows() - offset));
            let strings = |name| strings(&chunk, name);
            let ints = |name| ints(&chunk, name);
            let (tables, kinds, paths) = (
                strings(ORIGIN[0])?,
                strings(ORIGIN[3])?,
                strings("traversal_path")?,
            );
            let (source_kinds, target_kinds) = (strings("source_kind")?, strings("target_kind")?);
            let (ids, sub_ids, versions) =
                (ints(ORIGIN[1])?, ints(ORIGIN[2])?, ints(VERSION_COLUMN)?);
            let (source_ids, target_ids) = (ints("source_id")?, ints("target_id")?);
            let dead_values: Vec<bool> = dead
                .slice(offset, chunk.num_rows())
                .iter()
                .map(|value| value.unwrap_or(true))
                .collect();
            writer
                .insert_select(&sql, |query| {
                    query
                        .param("source_tables", tables)
                        .param("origin_ids", ids)
                        .param("origin_sub_ids", sub_ids)
                        .param("kinds", kinds)
                        .param("paths", paths)
                        .param("source_ids", source_ids)
                        .param("target_ids", target_ids)
                        .param("source_kinds", source_kinds)
                        .param("target_kinds", target_kinds)
                        .param("dead", dead_values)
                        .param("versions", versions)
                })
                .await?;
        }
    }
    let live = arrow::compute::not(&dead).map_err(arrow_error)?;
    let live = arrow::compute::filter_record_batch(&rows, &live).map_err(arrow_error)?;
    Ok(writer.write(table, vec![live], durability).await?)
}

fn latest_per_origin(rows: &RecordBatch) -> Result<UInt32Array, HandlerError> {
    let columns = ORIGIN
        .iter()
        .map(|name| {
            rows.column_by_name(name)
                .cloned()
                .ok_or_else(|| arrow_error(name))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let fields = columns
        .iter()
        .map(|column| SortField::new(column.data_type().clone()))
        .collect();
    let keys = RowConverter::new(fields)
        .and_then(|converter| converter.convert_columns(&columns))
        .map_err(arrow_error)?;
    let versions = ints(rows, VERSION_COLUMN)?;
    let mut latest: HashMap<_, u32> = HashMap::new();
    for row in 0..rows.num_rows() {
        let current = latest.entry(keys.row(row)).or_insert(row as u32);
        if versions[row] >= versions[*current as usize] {
            *current = row as u32;
        }
    }
    let mut rows: Vec<u32> = latest.into_values().collect();
    rows.sort_unstable();
    Ok(UInt32Array::from(rows))
}

fn strings(rows: &RecordBatch, name: &str) -> Result<Vec<String>, HandlerError> {
    let column = cast_column(rows, name, DataType::Utf8)?;
    Ok(column
        .as_string::<i32>()
        .iter()
        .map(|value| value.unwrap_or_default().to_string())
        .collect())
}

fn ints(rows: &RecordBatch, name: &str) -> Result<Vec<i64>, HandlerError> {
    let column = cast_column(rows, name, DataType::Int64)?;
    Ok(column
        .as_primitive::<Int64Type>()
        .iter()
        .map(Option::unwrap_or_default)
        .collect())
}

fn cast_column(rows: &RecordBatch, name: &str, to: DataType) -> Result<ArrayRef, HandlerError> {
    let column = rows.column_by_name(name).ok_or_else(|| arrow_error(name))?;
    cast(column, &to).map_err(arrow_error)
}

fn arrow_error(error: impl std::fmt::Display) -> HandlerError {
    HandlerError::Processing(format!("edge tombstones: {error}"))
}
