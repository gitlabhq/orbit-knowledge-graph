use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray, BooleanArray, RecordBatch, TimestampMicrosecondArray, UInt32Array,
};
use arrow::compute::{cast, concat_batches, take_record_batch};
use arrow::datatypes::{DataType, Int64Type};
use ontology::constants::{
    DELETED_COLUMN, EDGE_ORIGIN_ID_COLUMN, EDGE_ORIGIN_SUB_ID_COLUMN, EDGE_SOURCE_TABLE_COLUMN,
    RELATIONSHIP_KIND_COLUMN, SOURCE_ID_COLUMN, SOURCE_KIND_COLUMN, TARGET_ID_COLUMN,
    TARGET_KIND_COLUMN, TRAVERSAL_PATH_COLUMN, VERSION_COLUMN,
};

use crate::clickhouse::{ClickHouseWriter, WriteReport};
use crate::durability::WriteDurability;
use crate::handler::HandlerError;

const LOOKUP_CHUNK_SIZE: usize = 500;

const LOOKUP_SQL: &str = "\
    SELECT * FROM {table} \
    WHERE source_table = {source_table:String} \
      AND (traversal_path, origin_id, origin_sub_id) IN ( \
        SELECT tupleElement(k, 1), tupleElement(k, 2), tupleElement(k, 3) \
        FROM (SELECT arrayJoin(arrayZip( \
          {paths:Array(String)}, {origin_ids:Array(Int64)}, {origin_sub_ids:Array(Int64)} \
        )) AS k) \
      ) \
    ORDER BY _version DESC \
    LIMIT 1 BY traversal_path, source_table, origin_id, origin_sub_id";

#[derive(Hash, PartialEq, Eq, Clone)]
struct OriginKey {
    traversal_path: String,
    source_table: String,
    origin_id: i64,
    origin_sub_id: i64,
}

#[derive(PartialEq, Eq)]
struct EdgeEndpoints {
    source_id: i64,
    target_id: i64,
    source_kind: String,
    target_kind: String,
    relationship_kind: String,
}

struct IncomingEdge {
    row: u32,
    endpoints: EdgeEndpoints,
    version: i64,
    deleted: bool,
}

struct EdgeColumns {
    paths: Vec<String>,
    source_tables: Vec<String>,
    origin_ids: Vec<i64>,
    origin_sub_ids: Vec<i64>,
    source_ids: Vec<i64>,
    target_ids: Vec<i64>,
    source_kinds: Vec<String>,
    target_kinds: Vec<String>,
    relationship_kinds: Vec<String>,
    versions: Vec<i64>,
    deleted: Vec<bool>,
}

impl EdgeColumns {
    fn read(batch: &RecordBatch) -> Result<Self, HandlerError> {
        Ok(Self {
            paths: read_strings(batch, TRAVERSAL_PATH_COLUMN)?,
            source_tables: read_strings(batch, EDGE_SOURCE_TABLE_COLUMN)?,
            origin_ids: read_ints(batch, EDGE_ORIGIN_ID_COLUMN)?,
            origin_sub_ids: read_ints(batch, EDGE_ORIGIN_SUB_ID_COLUMN)?,
            source_ids: read_ints(batch, SOURCE_ID_COLUMN)?,
            target_ids: read_ints(batch, TARGET_ID_COLUMN)?,
            source_kinds: read_strings(batch, SOURCE_KIND_COLUMN)?,
            target_kinds: read_strings(batch, TARGET_KIND_COLUMN)?,
            relationship_kinds: read_strings(batch, RELATIONSHIP_KIND_COLUMN)?,
            versions: read_ints(batch, VERSION_COLUMN)?,
            deleted: read_bools(batch, DELETED_COLUMN)?,
        })
    }

    fn key(&self, row: usize) -> OriginKey {
        OriginKey {
            traversal_path: self.paths[row].clone(),
            source_table: self.source_tables[row].clone(),
            origin_id: self.origin_ids[row],
            origin_sub_id: self.origin_sub_ids[row],
        }
    }

    fn endpoints(&self, row: usize) -> EdgeEndpoints {
        EdgeEndpoints {
            source_id: self.source_ids[row],
            target_id: self.target_ids[row],
            source_kind: self.source_kinds[row].clone(),
            target_kind: self.target_kinds[row].clone(),
            relationship_kind: self.relationship_kinds[row].clone(),
        }
    }
}

pub(super) async fn write(
    writer: &ClickHouseWriter,
    table: &str,
    batches: Vec<RecordBatch>,
    durability: Option<WriteDurability>,
    replace_existing: bool,
) -> Result<WriteReport, HandlerError> {
    let Some(schema) = batches.first().map(RecordBatch::schema) else {
        return Ok(empty_report(table));
    };
    let rows = concat_batches(&schema, &batches).map_err(arrow_error)?;
    if rows.num_rows() == 0 {
        return Ok(empty_report(table));
    }

    let latest = collapse_latest(&rows)?;
    let mut report = empty_report(table);

    if replace_existing {
        let tombstones = fetch_tombstones(writer, table, &latest).await?;
        if !tombstones.is_empty() {
            let written = writer.write(table, tombstones, durability).await?;
            report.rows += written.rows;
            report.bytes += written.bytes;
        }
    }

    let mut live_indices: Vec<u32> = latest
        .values()
        .filter(|edge| !edge.deleted)
        .map(|edge| edge.row)
        .collect();
    if !live_indices.is_empty() {
        live_indices.sort_unstable();
        let live =
            take_record_batch(&rows, &UInt32Array::from(live_indices)).map_err(arrow_error)?;
        let written = writer.write(table, vec![live], durability).await?;
        report.rows += written.rows;
        report.bytes += written.bytes;
    }

    Ok(report)
}

fn collapse_latest(rows: &RecordBatch) -> Result<HashMap<OriginKey, IncomingEdge>, HandlerError> {
    let cols = EdgeColumns::read(rows)?;
    let mut latest: HashMap<OriginKey, IncomingEdge> = HashMap::with_capacity(rows.num_rows());
    for row in 0..rows.num_rows() {
        let key = cols.key(row);
        let version = cols.versions[row];
        let replace = latest
            .get(&key)
            .is_none_or(|current| version >= current.version);
        if replace {
            latest.insert(
                key,
                IncomingEdge {
                    row: row as u32,
                    endpoints: cols.endpoints(row),
                    version,
                    deleted: cols.deleted[row],
                },
            );
        }
    }
    Ok(latest)
}

async fn fetch_tombstones(
    writer: &ClickHouseWriter,
    table: &str,
    latest: &HashMap<OriginKey, IncomingEdge>,
) -> Result<Vec<RecordBatch>, HandlerError> {
    let sql = LOOKUP_SQL.replace("{table}", table);
    let mut by_source: BTreeMap<&str, Vec<&OriginKey>> = BTreeMap::new();
    for key in latest.keys() {
        by_source
            .entry(key.source_table.as_str())
            .or_default()
            .push(key);
    }

    let mut tombstones = Vec::new();
    for (source_table, keys) in by_source {
        for chunk in keys.chunks(LOOKUP_CHUNK_SIZE) {
            let paths: Vec<String> = chunk.iter().map(|k| k.traversal_path.clone()).collect();
            let origin_ids: Vec<i64> = chunk.iter().map(|k| k.origin_id).collect();
            let origin_sub_ids: Vec<i64> = chunk.iter().map(|k| k.origin_sub_id).collect();
            let existing = writer
                .query_arrow(&sql, |query| {
                    query
                        .param("source_table", source_table)
                        .param("paths", paths)
                        .param("origin_ids", origin_ids)
                        .param("origin_sub_ids", origin_sub_ids)
                })
                .await?;
            for old_batch in existing {
                if let Some(tombstone_batch) = build_tombstone_batch(&old_batch, latest)? {
                    tombstones.push(tombstone_batch);
                }
            }
        }
    }
    Ok(tombstones)
}

fn build_tombstone_batch(
    old_batch: &RecordBatch,
    latest: &HashMap<OriginKey, IncomingEdge>,
) -> Result<Option<RecordBatch>, HandlerError> {
    if old_batch.num_rows() == 0 {
        return Ok(None);
    }
    let old = EdgeColumns::read(old_batch)?;
    let mut indices = Vec::new();
    let mut versions = Vec::new();

    for row in 0..old_batch.num_rows() {
        if old.deleted[row] {
            continue;
        }
        let Some(incoming) = latest.get(&old.key(row)) else {
            continue;
        };
        if !incoming.deleted && old.endpoints(row) == incoming.endpoints {
            continue;
        }
        let tombstone_version = if incoming.deleted {
            incoming.version.max(old.versions[row])
        } else {
            incoming.version - 1
        };
        indices.push(row as u32);
        versions.push(tombstone_version);
    }

    if indices.is_empty() {
        return Ok(None);
    }

    let schema = old_batch.schema();
    let taken = take_record_batch(old_batch, &UInt32Array::from(indices)).map_err(arrow_error)?;
    let version_idx = schema.index_of(VERSION_COLUMN).map_err(arrow_error)?;
    let deleted_idx = schema.index_of(DELETED_COLUMN).map_err(arrow_error)?;

    let version_col = build_version_column(versions, schema.field(version_idx).data_type())?;
    let deleted_bool: ArrayRef = Arc::new(BooleanArray::from(vec![true; taken.num_rows()]));
    let deleted_col =
        cast(&deleted_bool, schema.field(deleted_idx).data_type()).map_err(arrow_error)?;

    let mut columns = taken.columns().to_vec();
    columns[version_idx] = version_col;
    columns[deleted_idx] = deleted_col;
    RecordBatch::try_new(schema, columns)
        .map(Some)
        .map_err(arrow_error)
}

fn build_version_column(
    versions: Vec<i64>,
    target_type: &DataType,
) -> Result<ArrayRef, HandlerError> {
    let array = match target_type {
        DataType::Timestamp(_, tz) => {
            TimestampMicrosecondArray::from(versions).with_timezone_opt(tz.clone())
        }
        _ => TimestampMicrosecondArray::from(versions).with_timezone("UTC"),
    };
    let array: ArrayRef = Arc::new(array);
    if array.data_type() == target_type {
        Ok(array)
    } else {
        cast(&array, target_type).map_err(arrow_error)
    }
}

fn read_strings(batch: &RecordBatch, name: &str) -> Result<Vec<String>, HandlerError> {
    let column = cast_column(batch, name, &DataType::Utf8)?;
    Ok(column
        .as_string::<i32>()
        .iter()
        .map(|value| value.unwrap_or_default().to_string())
        .collect())
}

fn read_ints(batch: &RecordBatch, name: &str) -> Result<Vec<i64>, HandlerError> {
    let column = cast_column(batch, name, &DataType::Int64)?;
    Ok(column
        .as_primitive::<Int64Type>()
        .iter()
        .map(Option::unwrap_or_default)
        .collect())
}

fn read_bools(batch: &RecordBatch, name: &str) -> Result<Vec<bool>, HandlerError> {
    let column = cast_column(batch, name, &DataType::Boolean)?;
    Ok(column
        .as_boolean()
        .iter()
        .map(|value| value.unwrap_or(true))
        .collect())
}

fn cast_column(batch: &RecordBatch, name: &str, to: &DataType) -> Result<ArrayRef, HandlerError> {
    let column = batch
        .column_by_name(name)
        .ok_or_else(|| arrow_error(name))?;
    cast(column, to).map_err(arrow_error)
}

fn empty_report(table: &str) -> WriteReport {
    WriteReport {
        table: table.to_string(),
        rows: 0,
        bytes: 0,
    }
}

fn arrow_error(error: impl std::fmt::Display) -> HandlerError {
    HandlerError::Processing(format!("edge tombstones: {error}"))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{Field, Schema, TimeUnit};

    use super::*;

    type TestEdgeRow = (
        &'static str,
        &'static str,
        i64,
        i64,
        i64,
        &'static str,
        &'static str,
        i64,
        &'static str,
        i64,
        bool,
    );

    fn edge_batch(rows: Vec<TestEdgeRow>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(TRAVERSAL_PATH_COLUMN, DataType::Utf8, false),
            Field::new(EDGE_SOURCE_TABLE_COLUMN, DataType::Utf8, false),
            Field::new(EDGE_ORIGIN_ID_COLUMN, DataType::Int64, false),
            Field::new(EDGE_ORIGIN_SUB_ID_COLUMN, DataType::Int64, false),
            Field::new(SOURCE_ID_COLUMN, DataType::Int64, false),
            Field::new(SOURCE_KIND_COLUMN, DataType::Utf8, false),
            Field::new(RELATIONSHIP_KIND_COLUMN, DataType::Utf8, false),
            Field::new(TARGET_ID_COLUMN, DataType::Int64, false),
            Field::new(TARGET_KIND_COLUMN, DataType::Utf8, false),
            Field::new(
                VERSION_COLUMN,
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new(DELETED_COLUMN, DataType::Boolean, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.4))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.5))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.6))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.7))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.8))),
                Arc::new(
                    TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.9))
                        .with_timezone("UTC"),
                ),
                Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.10)))),
            ],
        )
        .expect("valid test edge batch")
    }

    #[test]
    fn delete_at_same_microsecond_does_not_lose_to_live_version() {
        let old = edge_batch(vec![(
            "1/2/",
            "HAS_LABEL_siphon_label_links",
            501,
            0,
            10,
            "MergeRequest",
            "HAS_LABEL",
            1,
            "Label",
            1_000,
            false,
        )]);
        let incoming = edge_batch(vec![(
            "1/2/",
            "HAS_LABEL_siphon_label_links",
            501,
            0,
            0,
            "MergeRequest",
            "HAS_LABEL",
            0,
            "Label",
            1_000,
            true,
        )]);
        let latest = collapse_latest(&incoming).unwrap();
        let tombstones = build_tombstone_batch(&old, &latest).unwrap().unwrap();
        let cols = EdgeColumns::read(&tombstones).unwrap();
        assert_eq!(cols.versions, vec![1_000]);
        assert_eq!(cols.deleted, vec![true]);
        assert_eq!(cols.source_ids, vec![10]);
        assert_eq!(cols.target_ids, vec![1]);
    }

    #[test]
    fn endpoint_change_tombstones_old_row_at_version_minus_one_and_skips_unchanged() {
        let old = edge_batch(vec![
            (
                "1/2/",
                "CONTAINS_siphon_work_item_parent_links",
                10,
                0,
                1,
                "WorkItem",
                "CONTAINS",
                2,
                "WorkItem",
                1_000,
                false,
            ),
            (
                "1/2/",
                "CONTAINS_siphon_work_item_parent_links",
                11,
                0,
                1,
                "WorkItem",
                "CONTAINS",
                3,
                "WorkItem",
                1_000,
                false,
            ),
        ]);
        let incoming = edge_batch(vec![
            (
                "1/2/",
                "CONTAINS_siphon_work_item_parent_links",
                10,
                0,
                9,
                "WorkItem",
                "CONTAINS",
                2,
                "WorkItem",
                2_000,
                false,
            ),
            (
                "1/2/",
                "CONTAINS_siphon_work_item_parent_links",
                11,
                0,
                1,
                "WorkItem",
                "CONTAINS",
                3,
                "WorkItem",
                2_000,
                false,
            ),
        ]);
        let latest = collapse_latest(&incoming).unwrap();
        let tombstones = build_tombstone_batch(&old, &latest).unwrap().unwrap();
        let cols = EdgeColumns::read(&tombstones).unwrap();
        assert_eq!(cols.origin_ids, vec![10]);
        assert_eq!(cols.source_ids, vec![1]);
        assert_eq!(cols.versions, vec![1_999]);
        assert_eq!(cols.deleted, vec![true]);
    }
}
