use std::collections::{BTreeSet, HashMap};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, StringArray};
use arrow::compute::{cast, interleave};
use arrow::datatypes::{DataType, Int64Type};
use arrow::record_batch::RecordBatch;
use ontology::constants::{
    DEFAULT_PRIMARY_KEY, DELETED_COLUMN, TRAVERSAL_PATH_COLUMN, VERSION_COLUMN,
};
use orbit_utils::strings::quote_ident;
use serde_json::json;

use super::datalake::DatalakeQuery;
use crate::handler::HandlerError;

const LAST_INDEXED_ROWS_SQL: &str = "SELECT traversal_path, id, {columns} \
     FROM {table} \
     WHERE traversal_path IN {paths:Array(String)} \
     AND id IN {ids:Array(Int64)} \
     AND _deleted = false \
     ORDER BY traversal_path, id, _version DESC \
     LIMIT 1 BY traversal_path, id";

const KEYS_PER_GRAPH_READ: usize = 10_000;

#[derive(Debug, Clone)]
pub(in crate::modules::sdlc) struct StoredColumn {
    pub source: String,
    pub stored: String,
}

#[derive(Debug, Clone)]
pub(in crate::modules::sdlc) struct DeletedRowLookup {
    pub columns: Vec<String>,
    pub sql: String,
}

pub(in crate::modules::sdlc) struct FilledPage {
    pub blocks: Vec<RecordBatch>,
    pub deleted_rows: usize,
    pub graph_keys: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct NodeKey {
    traversal_path: String,
    id: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct RowLocation {
    block: usize,
    row: usize,
}

struct DeletedRow {
    key: NodeKey,
    location: RowLocation,
}

struct LiveRow {
    version: i64,
    location: RowLocation,
}

struct PageIndex {
    deleted_rows: Vec<DeletedRow>,
    newest_live_rows: HashMap<NodeKey, LiveRow>,
}

impl DeletedRowLookup {
    pub fn new(node_table: &str, columns: &[StoredColumn]) -> Self {
        let mut selected = Vec::new();
        let mut source_names = Vec::new();
        for column in columns {
            selected.push(format!(
                "{} AS {}",
                quote_ident(&column.stored),
                quote_ident(&column.source)
            ));
            source_names.push(column.source.clone());
        }

        let sql = LAST_INDEXED_ROWS_SQL
            .replace("{table}", node_table)
            .replace("{columns}", &selected.join(", "));
        Self {
            columns: source_names,
            sql,
        }
    }

    pub async fn fill_deleted_rows(
        &self,
        graph: &dyn DatalakeQuery,
        blocks: Vec<RecordBatch>,
    ) -> Result<FilledPage, HandlerError> {
        if !has_deleted_rows(&blocks)? {
            return Ok(FilledPage {
                blocks,
                deleted_rows: 0,
                graph_keys: 0,
            });
        }

        let page = PageIndex::build(&blocks)?;
        let missing_keys = page.deleted_keys_without_live_copy();
        let graph_blocks = self.read_last_indexed_rows(graph, &missing_keys).await?;
        let graph_rows = index_graph_rows(&graph_blocks, blocks.len())?;

        let mut sources: HashMap<RowLocation, RowLocation> = HashMap::new();
        for deleted in &page.deleted_rows {
            if let Some(live) = page.newest_live_rows.get(&deleted.key) {
                sources.insert(deleted.location, live.location);
            } else if let Some(graph_row) = graph_rows.get(&deleted.key) {
                sources.insert(deleted.location, *graph_row);
            }
        }

        let blocks = self.rewrite_deleted_columns(blocks, &graph_blocks, &sources)?;
        Ok(FilledPage {
            blocks,
            deleted_rows: page.deleted_rows.len(),
            graph_keys: missing_keys.len(),
        })
    }

    async fn read_last_indexed_rows(
        &self,
        graph: &dyn DatalakeQuery,
        keys: &[NodeKey],
    ) -> Result<Vec<RecordBatch>, HandlerError> {
        let mut blocks = Vec::new();
        for chunk in keys.chunks(KEYS_PER_GRAPH_READ) {
            let mut paths = BTreeSet::new();
            let mut ids = Vec::new();
            for key in chunk {
                paths.insert(key.traversal_path.as_str());
                ids.push(key.id);
            }

            let params = json!({ "paths": paths, "ids": ids });
            let found = graph
                .query_batches(&self.sql, params, None)
                .await
                .map_err(|err| fill_error(format!("reading the last indexed rows: {err}")))?;
            blocks.extend(found);
        }
        Ok(blocks)
    }

    fn rewrite_deleted_columns(
        &self,
        blocks: Vec<RecordBatch>,
        graph_blocks: &[RecordBatch],
        sources: &HashMap<RowLocation, RowLocation>,
    ) -> Result<Vec<RecordBatch>, HandlerError> {
        if sources.is_empty() {
            return Ok(blocks);
        }

        let mut arrays_by_column = Vec::new();
        for column in &self.columns {
            arrays_by_column.push(collect_column_arrays(column, &blocks, graph_blocks)?);
        }

        let mut rewritten = Vec::new();
        for (block_index, block) in blocks.iter().enumerate() {
            let mut picks = Vec::new();
            let mut changed = false;
            for row in 0..block.num_rows() {
                let location = RowLocation {
                    block: block_index,
                    row,
                };
                match sources.get(&location) {
                    Some(source) => {
                        picks.push((source.block, source.row));
                        changed = true;
                    }
                    None => picks.push((block_index, row)),
                }
            }

            if !changed {
                rewritten.push(block.clone());
                continue;
            }
            rewritten.push(replace_columns(
                block,
                &self.columns,
                &arrays_by_column,
                &picks,
            )?);
        }
        Ok(rewritten)
    }
}

impl PageIndex {
    fn build(blocks: &[RecordBatch]) -> Result<Self, HandlerError> {
        let mut index = PageIndex {
            deleted_rows: Vec::new(),
            newest_live_rows: HashMap::new(),
        };

        for (block_index, block) in blocks.iter().enumerate() {
            let paths = string_column(block, TRAVERSAL_PATH_COLUMN)?;
            let ids = int64_column(block, DEFAULT_PRIMARY_KEY)?;
            let versions = int64_column(block, VERSION_COLUMN)?;
            let deleted = boolean_column(block, DELETED_COLUMN)?;

            for row in 0..block.num_rows() {
                let key = NodeKey {
                    traversal_path: paths.value(row).to_string(),
                    id: ids.value(row),
                };
                let location = RowLocation {
                    block: block_index,
                    row,
                };
                if deleted.value(row) {
                    index.deleted_rows.push(DeletedRow { key, location });
                } else {
                    index.remember_live_row(key, versions.value(row), location);
                }
            }
        }
        Ok(index)
    }

    fn remember_live_row(&mut self, key: NodeKey, version: i64, location: RowLocation) {
        if let Some(known) = self.newest_live_rows.get(&key)
            && known.version >= version
        {
            return;
        }
        self.newest_live_rows
            .insert(key, LiveRow { version, location });
    }

    fn deleted_keys_without_live_copy(&self) -> Vec<NodeKey> {
        let mut keys = BTreeSet::new();
        for deleted in &self.deleted_rows {
            if !self.newest_live_rows.contains_key(&deleted.key) {
                keys.insert(deleted.key.clone());
            }
        }
        keys.into_iter().collect()
    }
}

fn has_deleted_rows(blocks: &[RecordBatch]) -> Result<bool, HandlerError> {
    for block in blocks {
        if boolean_column(block, DELETED_COLUMN)?.true_count() > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

fn index_graph_rows(
    graph_blocks: &[RecordBatch],
    first_block_index: usize,
) -> Result<HashMap<NodeKey, RowLocation>, HandlerError> {
    let mut rows = HashMap::new();
    for (offset, block) in graph_blocks.iter().enumerate() {
        let paths = string_column(block, TRAVERSAL_PATH_COLUMN)?;
        let ids = int64_column(block, DEFAULT_PRIMARY_KEY)?;
        for row in 0..block.num_rows() {
            let key = NodeKey {
                traversal_path: paths.value(row).to_string(),
                id: ids.value(row),
            };
            let location = RowLocation {
                block: first_block_index + offset,
                row,
            };
            rows.insert(key, location);
        }
    }
    Ok(rows)
}

fn collect_column_arrays(
    column: &str,
    blocks: &[RecordBatch],
    graph_blocks: &[RecordBatch],
) -> Result<Vec<ArrayRef>, HandlerError> {
    let mut arrays = Vec::new();
    for block in blocks {
        arrays.push(column_array(block, column)?);
    }
    let Some(page_type) = arrays.first().map(|array| array.data_type().clone()) else {
        return Ok(arrays);
    };
    for block in graph_blocks {
        let graph_array = column_array(block, column)?;
        arrays.push(cast(graph_array.as_ref(), &page_type).map_err(arrow_error)?);
    }
    Ok(arrays)
}

fn replace_columns(
    block: &RecordBatch,
    columns: &[String],
    arrays_by_column: &[Vec<ArrayRef>],
    picks: &[(usize, usize)],
) -> Result<RecordBatch, HandlerError> {
    let schema = block.schema();
    let mut arrays = block.columns().to_vec();
    for (column, column_arrays) in columns.iter().zip(arrays_by_column) {
        let position = schema.index_of(column).map_err(arrow_error)?;
        let mut inputs: Vec<&dyn Array> = Vec::new();
        for array in column_arrays {
            inputs.push(array.as_ref());
        }
        arrays[position] = interleave(&inputs, picks).map_err(arrow_error)?;
    }
    RecordBatch::try_new(schema, arrays).map_err(arrow_error)
}

fn string_column(block: &RecordBatch, column: &str) -> Result<StringArray, HandlerError> {
    let array =
        cast(column_array(block, column)?.as_ref(), &DataType::Utf8).map_err(arrow_error)?;
    Ok(array.as_string::<i32>().clone())
}

fn int64_column(block: &RecordBatch, column: &str) -> Result<Int64Array, HandlerError> {
    let array =
        cast(column_array(block, column)?.as_ref(), &DataType::Int64).map_err(arrow_error)?;
    Ok(array.as_primitive::<Int64Type>().clone())
}

fn boolean_column(block: &RecordBatch, column: &str) -> Result<BooleanArray, HandlerError> {
    let array =
        cast(column_array(block, column)?.as_ref(), &DataType::Boolean).map_err(arrow_error)?;
    Ok(array.as_boolean().clone())
}

fn column_array(block: &RecordBatch, column: &str) -> Result<ArrayRef, HandlerError> {
    match block.column_by_name(column) {
        Some(array) => Ok(array.clone()),
        None => Err(fill_error(format!("block has no column '{column}'"))),
    }
}

fn arrow_error(err: arrow::error::ArrowError) -> HandlerError {
    fill_error(err.to_string())
}

fn fill_error(message: String) -> HandlerError {
    HandlerError::Processing(format!("filling deleted rows: {message}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{BooleanArray, Int64Array, StringArray, TimestampMicrosecondArray};
    use arrow::datatypes::{Field, Schema, TimeUnit};
    use async_trait::async_trait;
    use futures::stream;

    use super::*;
    use crate::modules::sdlc::datalake::{DatalakeError, RecordBatchStream};
    use crate::modules::sdlc::test_helpers::{EmptyDatalake, FailingDatalake};

    struct GraphRows(Vec<RecordBatch>);

    #[async_trait]
    impl DatalakeQuery for GraphRows {
        async fn query_arrow(
            &self,
            _sql: &str,
            _params: serde_json::Value,
            _max_block_size: Option<u64>,
        ) -> Result<RecordBatchStream<'_>, DatalakeError> {
            Ok(Box::pin(stream::iter(self.0.clone().into_iter().map(Ok))))
        }

        async fn query_batches(
            &self,
            _sql: &str,
            _params: serde_json::Value,
            _max_block_size: Option<u64>,
        ) -> Result<Vec<RecordBatch>, DatalakeError> {
            Ok(self.0.clone())
        }
    }

    fn lookup() -> DeletedRowLookup {
        DeletedRowLookup::new(
            "gl_job",
            &[
                StoredColumn {
                    source: "project_id".to_string(),
                    stored: "project_id".to_string(),
                },
                StoredColumn {
                    source: "stage_id".to_string(),
                    stored: "stage_id".to_string(),
                },
            ],
        )
    }

    struct JobRow {
        id: i64,
        project_id: i64,
        stage_id: Option<i64>,
        version: i64,
        deleted: bool,
    }

    fn page_block(rows: &[JobRow]) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("traversal_path", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("project_id", DataType::Int64, false),
            Field::new("stage_id", DataType::Int64, true),
            Field::new(
                "_version",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("_deleted", DataType::Boolean, false),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(vec!["1/100/7/"; rows.len()])),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|r| r.project_id),
                )),
                Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.stage_id))),
                Arc::new(
                    TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.version))
                        .with_timezone("UTC"),
                ),
                Arc::new(BooleanArray::from_iter(
                    rows.iter().map(|r| Some(r.deleted)),
                )),
            ],
        )
        .expect("valid page block")
    }

    fn graph_block(id: i64, project_id: i64, stage_id: i64) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("traversal_path", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("project_id", DataType::Int64, false),
            Field::new("stage_id", DataType::Int64, true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(vec!["1/100/7/"])),
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(Int64Array::from(vec![project_id])),
                Arc::new(Int64Array::from(vec![Some(stage_id)])),
            ],
        )
        .expect("valid graph block")
    }

    fn delete_with_only_the_key(id: i64, version: i64) -> JobRow {
        JobRow {
            id,
            project_id: 0,
            stage_id: None,
            version,
            deleted: true,
        }
    }

    fn live(id: i64, project_id: i64, stage_id: i64, version: i64) -> JobRow {
        JobRow {
            id,
            project_id,
            stage_id: Some(stage_id),
            version,
            deleted: false,
        }
    }

    fn endpoints(block: &RecordBatch) -> Vec<(i64, i64, Option<i64>)> {
        let ids = int64_column(block, "id").expect("id");
        let projects = block
            .column_by_name("project_id")
            .expect("project_id")
            .as_primitive::<Int64Type>();
        let stages = block
            .column_by_name("stage_id")
            .expect("stage_id")
            .as_primitive::<Int64Type>();
        (0..block.num_rows())
            .map(|row| {
                (
                    ids.value(row),
                    projects.value(row),
                    stages.is_valid(row).then(|| stages.value(row)),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn a_delete_row_takes_the_endpoints_of_the_newest_live_row_in_the_page() {
        let page = vec![
            page_block(&[live(5, 7, 2, 10), live(5, 7, 3, 20)]),
            page_block(&[delete_with_only_the_key(5, 30), live(6, 7, 3, 10)]),
        ];

        let filled = lookup()
            .fill_deleted_rows(&FailingDatalake, page)
            .await
            .expect("fills from the page");

        assert_eq!(
            endpoints(&filled.blocks[1]),
            [(5, 7, Some(3)), (6, 7, Some(3))]
        );
        assert_eq!((filled.deleted_rows, filled.graph_keys), (1, 0));
    }

    #[tokio::test]
    async fn a_delete_row_without_a_live_row_in_the_page_takes_the_endpoints_from_the_graph() {
        let page = vec![page_block(&[delete_with_only_the_key(5, 30)])];
        let graph = GraphRows(vec![graph_block(5, 7, 3)]);

        let filled = lookup()
            .fill_deleted_rows(&graph, page)
            .await
            .expect("fills from the graph");

        assert_eq!(endpoints(&filled.blocks[0]), [(5, 7, Some(3))]);
        assert_eq!((filled.deleted_rows, filled.graph_keys), (1, 1));
    }

    #[tokio::test]
    async fn a_delete_row_that_the_graph_never_saw_keeps_its_values() {
        let page = vec![page_block(&[delete_with_only_the_key(5, 30)])];

        let filled = lookup()
            .fill_deleted_rows(&EmptyDatalake, page)
            .await
            .expect("fills nothing");

        assert_eq!(endpoints(&filled.blocks[0]), [(5, 0, None)]);
    }

    #[tokio::test]
    async fn a_page_without_delete_rows_does_not_read_the_graph() {
        let page = vec![page_block(&[live(5, 7, 3, 10)])];

        let filled = lookup()
            .fill_deleted_rows(&FailingDatalake, page)
            .await
            .expect("returns the page as it is");

        assert_eq!(endpoints(&filled.blocks[0]), [(5, 7, Some(3))]);
        assert_eq!((filled.deleted_rows, filled.graph_keys), (0, 0));
    }

    #[tokio::test]
    async fn a_failed_graph_read_fails_the_page() {
        let page = vec![page_block(&[delete_with_only_the_key(5, 30)])];

        let result = lookup().fill_deleted_rows(&FailingDatalake, page).await;

        assert!(result.is_err());
    }
}
