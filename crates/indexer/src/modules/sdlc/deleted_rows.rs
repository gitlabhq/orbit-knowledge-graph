use std::collections::{BTreeSet, HashMap};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use arrow::compute::{cast, interleave};
use arrow::datatypes::{DataType, Int64Type};
use arrow::record_batch::RecordBatch;
use ontology::constants::{
    DEFAULT_PRIMARY_KEY, DELETED_COLUMN, TRAVERSAL_PATH_COLUMN, VERSION_COLUMN,
};
use serde_json::json;

use super::datalake::DatalakeQuery;
use super::plan::LastIndexedRowLookup;
use crate::handler::HandlerError;

const GRAPH_LOOKUP_CHUNK_SIZE: usize = 10_000;

type NodeKey = (String, i64);

#[derive(Clone, Copy)]
struct RowLocation {
    block: usize,
    row: usize,
}

impl LastIndexedRowLookup {
    pub(in crate::modules::sdlc) async fn fill_deleted_rows(
        &self,
        graph: &dyn DatalakeQuery,
        page: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, HandlerError> {
        let deleted_flags = page
            .iter()
            .map(read_deleted_flags)
            .collect::<Result<Vec<_>, _>>()?;
        if deleted_flags.iter().all(|flags| flags.true_count() == 0) {
            return Ok(page);
        }

        let mut deleted_rows: Vec<(RowLocation, NodeKey)> = Vec::new();
        let mut newest_live: HashMap<NodeKey, (i64, RowLocation)> = HashMap::new();
        for (block_index, block) in page.iter().enumerate() {
            let (paths, ids) = read_node_keys(block)?;
            let versions = cast_column(block, VERSION_COLUMN, &DataType::Int64)?;
            let versions = versions.as_primitive::<Int64Type>();
            for row in 0..block.num_rows() {
                let key = (paths.value(row).to_string(), ids.value(row));
                let location = RowLocation {
                    block: block_index,
                    row,
                };
                if deleted_flags[block_index].value(row) {
                    deleted_rows.push((location, key));
                    continue;
                }
                let version = versions.value(row);
                if newest_live
                    .get(&key)
                    .is_none_or(|(newest, _)| version > *newest)
                {
                    newest_live.insert(key, (version, location));
                }
            }
        }

        let keys_without_live_row: Vec<&NodeKey> = deleted_rows
            .iter()
            .map(|(_, key)| key)
            .filter(|key| !newest_live.contains_key(*key))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let graph_blocks = read_last_indexed_rows(graph, self, &keys_without_live_row).await?;

        let mut graph_rows: HashMap<NodeKey, RowLocation> = HashMap::new();
        for (block_index, block) in graph_blocks.iter().enumerate() {
            let (paths, ids) = read_node_keys(block)?;
            for row in 0..block.num_rows() {
                graph_rows.insert(
                    (paths.value(row).to_string(), ids.value(row)),
                    RowLocation {
                        block: page.len() + block_index,
                        row,
                    },
                );
            }
        }

        let mut sources_by_row: HashMap<(usize, usize), RowLocation> = HashMap::new();
        for (location, key) in &deleted_rows {
            let source = newest_live
                .get(key)
                .map(|(_, live)| *live)
                .or_else(|| graph_rows.get(key).copied());
            if let Some(source) = source {
                sources_by_row.insert((location.block, location.row), source);
            }
        }
        if sources_by_row.is_empty() {
            return Ok(page);
        }

        let column_sources = self
            .columns
            .iter()
            .map(|column| collect_column_sources(column, &page, &graph_blocks))
            .collect::<Result<Vec<_>, _>>()?;

        page.into_iter()
            .enumerate()
            .map(|(block_index, block)| {
                if deleted_flags[block_index].true_count() == 0 {
                    return Ok(block);
                }
                let indices: Vec<(usize, usize)> = (0..block.num_rows())
                    .map(|row| {
                        sources_by_row
                            .get(&(block_index, row))
                            .map_or((block_index, row), |source| (source.block, source.row))
                    })
                    .collect();
                rewrite_deleted_columns(block, &self.columns, &column_sources, &indices)
            })
            .collect()
    }
}

async fn read_last_indexed_rows(
    graph: &dyn DatalakeQuery,
    lookup: &LastIndexedRowLookup,
    keys: &[&NodeKey],
) -> Result<Vec<RecordBatch>, HandlerError> {
    let mut blocks = Vec::new();
    for chunk in keys.chunks(GRAPH_LOOKUP_CHUNK_SIZE) {
        let paths: BTreeSet<&str> = chunk.iter().map(|(path, _)| path.as_str()).collect();
        let ids: Vec<i64> = chunk.iter().map(|(_, id)| *id).collect();
        let params = json!({ "paths": paths, "ids": ids });
        let found = graph
            .query_batches(&lookup.sql, params, None)
            .await
            .map_err(|err| {
                HandlerError::Processing(format!(
                    "reading the last live node rows from the graph: {err}"
                ))
            })?;
        blocks.extend(found);
    }
    Ok(blocks)
}

fn collect_column_sources(
    column: &str,
    page: &[RecordBatch],
    graph_blocks: &[RecordBatch],
) -> Result<Vec<ArrayRef>, HandlerError> {
    let mut sources = page
        .iter()
        .map(|block| page_column(block, column))
        .collect::<Result<Vec<_>, _>>()?;
    let Some(data_type) = sources.first().map(|source| source.data_type().clone()) else {
        return Ok(sources);
    };
    for block in graph_blocks {
        sources.push(cast_column(block, column, &data_type)?);
    }
    Ok(sources)
}

fn rewrite_deleted_columns(
    block: RecordBatch,
    columns: &[String],
    column_sources: &[Vec<ArrayRef>],
    indices: &[(usize, usize)],
) -> Result<RecordBatch, HandlerError> {
    let schema = block.schema();
    let mut arrays = block.columns().to_vec();
    for (column, sources) in columns.iter().zip(column_sources) {
        let position = schema.index_of(column).map_err(arrow_error)?;
        let sources: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
        arrays[position] = interleave(&sources, indices).map_err(arrow_error)?;
    }
    RecordBatch::try_new(schema, arrays).map_err(arrow_error)
}

fn read_deleted_flags(block: &RecordBatch) -> Result<BooleanArray, HandlerError> {
    Ok(cast_column(block, DELETED_COLUMN, &DataType::Boolean)?
        .as_boolean()
        .clone())
}

fn read_node_keys(
    block: &RecordBatch,
) -> Result<(arrow::array::StringArray, arrow::array::Int64Array), HandlerError> {
    let paths = cast_column(block, TRAVERSAL_PATH_COLUMN, &DataType::Utf8)?;
    let ids = cast_column(block, DEFAULT_PRIMARY_KEY, &DataType::Int64)?;
    Ok((
        paths.as_string::<i32>().clone(),
        ids.as_primitive::<Int64Type>().clone(),
    ))
}

fn cast_column(
    block: &RecordBatch,
    column: &str,
    data_type: &DataType,
) -> Result<ArrayRef, HandlerError> {
    cast(page_column(block, column)?.as_ref(), data_type).map_err(arrow_error)
}

fn page_column(block: &RecordBatch, column: &str) -> Result<ArrayRef, HandlerError> {
    block.column_by_name(column).cloned().ok_or_else(|| {
        HandlerError::Processing(format!(
            "filling deleted rows: block has no column '{column}'"
        ))
    })
}

fn arrow_error(err: arrow::error::ArrowError) -> HandlerError {
    HandlerError::Processing(format!("filling deleted rows: {err}"))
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

    fn lookup() -> LastIndexedRowLookup {
        LastIndexedRowLookup {
            columns: vec!["project_id".to_string(), "stage_id".to_string()],
            sql: "SELECT 1".to_string(),
        }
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
        let (_, ids) = read_node_keys(block).expect("keys");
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

        assert_eq!(endpoints(&filled[1]), [(5, 7, Some(3)), (6, 7, Some(3))]);
    }

    #[tokio::test]
    async fn a_delete_row_without_a_live_row_in_the_page_takes_the_endpoints_from_the_graph() {
        let page = vec![page_block(&[delete_with_only_the_key(5, 30)])];
        let graph = GraphRows(vec![graph_block(5, 7, 3)]);

        let filled = lookup()
            .fill_deleted_rows(&graph, page)
            .await
            .expect("fills from the graph");

        assert_eq!(endpoints(&filled[0]), [(5, 7, Some(3))]);
    }

    #[tokio::test]
    async fn a_delete_row_that_the_graph_never_saw_keeps_its_values() {
        let page = vec![page_block(&[delete_with_only_the_key(5, 30)])];

        let filled = lookup()
            .fill_deleted_rows(&EmptyDatalake, page)
            .await
            .expect("fills nothing");

        assert_eq!(endpoints(&filled[0]), [(5, 0, None)]);
    }

    #[tokio::test]
    async fn a_page_without_delete_rows_does_not_read_the_graph() {
        let page = vec![page_block(&[live(5, 7, 3, 10)])];

        let filled = lookup()
            .fill_deleted_rows(&FailingDatalake, page)
            .await
            .expect("returns the page as it is");

        assert_eq!(endpoints(&filled[0]), [(5, 7, Some(3))]);
    }

    #[tokio::test]
    async fn a_failed_graph_read_fails_the_page() {
        let page = vec![page_block(&[delete_with_only_the_key(5, 30)])];

        let result = lookup().fill_deleted_rows(&FailingDatalake, page).await;

        assert!(result.is_err());
    }
}
