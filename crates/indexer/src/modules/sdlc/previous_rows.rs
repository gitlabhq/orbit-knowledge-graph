use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, StringArray, new_null_array,
};
use arrow::compute::kernels::boolean::or;
use arrow::compute::kernels::cmp::distinct;
use arrow::compute::{cast, concat_batches, filter_record_batch, interleave};
use arrow::datatypes::{DataType, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use ontology::constants::{
    DEFAULT_PRIMARY_KEY, DELETED_COLUMN, TRAVERSAL_PATH_COLUMN, VERSION_COLUMN,
};
use orbit_utils::strings::quote_ident;
use serde_json::json;

use super::datalake::DatalakeQuery;
use super::transform::BlockTransform;
use crate::handler::HandlerError;

const PREVIOUS_ROWS_SQL: &str = "SELECT * EXCEPT (_deleted) \
     FROM ( \
       SELECT traversal_path, id, {columns}, _deleted \
       FROM {table} \
       WHERE (traversal_path, id) IN arrayZip({paths:Array(String)}, {ids:Array(Int64)}) \
       ORDER BY traversal_path, id, _version DESC \
       LIMIT 1 BY traversal_path, id \
     ) \
     WHERE _deleted = false";

const KEYS_PER_GRAPH_READ: usize = 10_000;

const EDGE_KEY_COLUMNS: [&str; 6] = [
    TRAVERSAL_PATH_COLUMN,
    "relationship_kind",
    "source_id",
    "source_kind",
    "target_id",
    "target_kind",
];

#[derive(Debug, Clone)]
pub(in crate::modules::sdlc) struct StoredColumn {
    pub source: String,
    pub stored: String,
}

#[derive(Debug, Clone)]
pub(in crate::modules::sdlc) struct PreviousRows {
    pub node_table: String,
    pub sql: String,
}

pub(in crate::modules::sdlc) struct ComparedPage {
    pub outputs: Vec<Vec<RecordBatch>>,
    pub previous_rows: usize,
    pub stale_edges: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct NodeKey {
    traversal_path: String,
    id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct EdgeKey {
    traversal_path: String,
    relationship_kind: String,
    source_id: i64,
    source_kind: String,
    target_id: i64,
    target_kind: String,
}

struct RowVersion {
    version: i64,
    block: usize,
    row: usize,
}

impl PreviousRows {
    pub fn new(node_table: &str, columns: &[StoredColumn]) -> Self {
        let mut selected = Vec::new();
        for column in columns {
            selected.push(format!(
                "{} AS {}",
                quote_ident(&column.stored),
                quote_ident(&column.source)
            ));
        }

        let sql = PREVIOUS_ROWS_SQL
            .replace("{table}", node_table)
            .replace("{columns}", &selected.join(", "));
        Self {
            node_table: node_table.to_string(),
            sql,
        }
    }

    pub async fn compare_page(
        &self,
        graph: &dyn DatalakeQuery,
        transform: &dyn BlockTransform,
        blocks: Vec<RecordBatch>,
    ) -> Result<ComparedPage, HandlerError> {
        let rows = keep_newest_row_per_key(blocks)?;
        let node_output = output_index(transform, &self.node_table)?;

        let (mut outputs, previous) = tokio::try_join!(
            transform_blocks(transform, &rows),
            self.read_previous_rows(graph, &rows),
        )?;

        let mut live_edges = HashSet::new();
        for (index, batches) in outputs.iter_mut().enumerate() {
            if index == node_output {
                continue;
            }
            keep_live_edges(batches)?;
            for batch in batches.iter() {
                live_edges.extend(edge_keys(batch)?);
            }
        }

        let previous_rows = previous.as_ref().map_or(0, RecordBatch::num_rows);
        let changed = match previous {
            Some(previous) => keep_rows_whose_edge_columns_changed(&previous, &rows)?,
            None => None,
        };
        let old_outputs = match changed {
            Some(changed) => {
                let tombstones = shape_as_page_tombstones(&changed, &rows)?;
                transform_blocks(transform, &[tombstones]).await?
            }
            None => Vec::new(),
        };

        let mut stale_edges = 0;
        for (index, batches) in old_outputs.into_iter().enumerate() {
            if index == node_output {
                continue;
            }
            for batch in batches {
                let stale = drop_edges_in(&batch, &live_edges)?;
                stale_edges += stale.num_rows();
                if stale.num_rows() > 0 {
                    outputs[index].push(stale);
                }
            }
        }

        Ok(ComparedPage {
            outputs,
            previous_rows,
            stale_edges,
        })
    }

    async fn read_previous_rows(
        &self,
        graph: &dyn DatalakeQuery,
        rows: &[RecordBatch],
    ) -> Result<Option<RecordBatch>, HandlerError> {
        let mut keys = BTreeSet::new();
        for block in rows {
            keys.extend(node_keys(block)?);
        }
        let keys: Vec<NodeKey> = keys.into_iter().collect();

        let mut previous = Vec::new();
        for chunk in keys.chunks(KEYS_PER_GRAPH_READ) {
            let mut paths = Vec::new();
            let mut ids = Vec::new();
            for key in chunk {
                paths.push(key.traversal_path.as_str());
                ids.push(key.id);
            }

            let params = json!({ "paths": paths, "ids": ids });
            let found = graph
                .query_batches(&self.sql, params, None)
                .await
                .map_err(|err| compare_error(format!("reading the previous rows: {err}")))?;
            previous.extend(found);
        }

        let Some(schema) = previous.first().map(RecordBatch::schema) else {
            return Ok(None);
        };
        let previous = concat_batches(&schema, &previous).map_err(arrow_error)?;
        Ok(Some(previous))
    }
}

fn keep_newest_row_per_key(blocks: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, HandlerError> {
    let mut newest: HashMap<NodeKey, RowVersion> = HashMap::new();
    for (block_index, block) in blocks.iter().enumerate() {
        let keys = node_keys(block)?;
        let versions = int64_column(block, VERSION_COLUMN)?;
        for (row, key) in keys.into_iter().enumerate() {
            let candidate = RowVersion {
                version: versions.value(row),
                block: block_index,
                row,
            };
            if let Some(known) = newest.get(&key)
                && known.version > candidate.version
            {
                continue;
            }
            newest.insert(key, candidate);
        }
    }

    let mut keep: Vec<Vec<bool>> = blocks
        .iter()
        .map(|block| vec![false; block.num_rows()])
        .collect();
    for row in newest.values() {
        keep[row.block][row.row] = true;
    }

    let mut kept = Vec::new();
    for (block, mask) in blocks.iter().zip(keep) {
        if mask.iter().all(|keep_row| *keep_row) {
            kept.push(block.clone());
            continue;
        }
        let filtered =
            filter_record_batch(block, &BooleanArray::from(mask)).map_err(arrow_error)?;
        if filtered.num_rows() > 0 {
            kept.push(filtered);
        }
    }
    Ok(kept)
}

fn keep_rows_whose_edge_columns_changed(
    previous: &RecordBatch,
    rows: &[RecordBatch],
) -> Result<Option<RecordBatch>, HandlerError> {
    let page_rows = page_rows_of(previous, rows)?;

    let mut changed = cast(
        page_column_for(rows, DELETED_COLUMN, &page_rows)?.as_ref(),
        &DataType::Boolean,
    )
    .map_err(arrow_error)?
    .as_boolean()
    .clone();

    for field in previous.schema().fields() {
        let name = field.name();
        if name == TRAVERSAL_PATH_COLUMN || name == DEFAULT_PRIMARY_KEY {
            continue;
        }
        let page_column = page_column_for(rows, name, &page_rows)?;
        let previous_column = cast(
            column_array(previous, name)?.as_ref(),
            page_column.data_type(),
        )
        .map_err(arrow_error)?;
        let differs = distinct(&previous_column, &page_column).map_err(arrow_error)?;
        changed = or(&changed, &differs).map_err(arrow_error)?;
    }

    let changed_rows = filter_record_batch(previous, &changed).map_err(arrow_error)?;
    if changed_rows.num_rows() == 0 {
        return Ok(None);
    }
    Ok(Some(changed_rows))
}

fn shape_as_page_tombstones(
    previous: &RecordBatch,
    rows: &[RecordBatch],
) -> Result<RecordBatch, HandlerError> {
    let Some(page_schema) = rows.first().map(RecordBatch::schema) else {
        return Err(compare_error("the page has no rows".to_string()));
    };
    let page_rows = page_rows_of(previous, rows)?;

    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for field in page_schema.fields() {
        let page_type = field.data_type();
        let array = if field.name() == VERSION_COLUMN {
            page_column_for(rows, VERSION_COLUMN, &page_rows)?
        } else if field.name() == DELETED_COLUMN {
            Arc::new(BooleanArray::from(vec![true; previous.num_rows()]))
        } else if let Some(column) = previous.column_by_name(field.name()) {
            cast(column.as_ref(), page_type).map_err(arrow_error)?
        } else {
            new_null_array(page_type, previous.num_rows())
        };
        fields.push(field.as_ref().clone().with_nullable(true));
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(arrow_error)
}

fn page_rows_of(
    previous: &RecordBatch,
    rows: &[RecordBatch],
) -> Result<Vec<(usize, usize)>, HandlerError> {
    let mut locations = HashMap::new();
    for (block, page_block) in rows.iter().enumerate() {
        for (row, key) in node_keys(page_block)?.into_iter().enumerate() {
            locations.insert(key, (block, row));
        }
    }

    let mut page_rows = Vec::new();
    for key in node_keys(previous)? {
        let Some(location) = locations.get(&key) else {
            return Err(compare_error(format!(
                "the graph returned key {} that is not on the page",
                key.id
            )));
        };
        page_rows.push(*location);
    }
    Ok(page_rows)
}

fn page_column_for(
    rows: &[RecordBatch],
    column: &str,
    page_rows: &[(usize, usize)],
) -> Result<ArrayRef, HandlerError> {
    let mut arrays = Vec::new();
    for block in rows {
        arrays.push(column_array(block, column)?);
    }
    let mut inputs: Vec<&dyn Array> = Vec::new();
    for array in &arrays {
        inputs.push(array.as_ref());
    }
    interleave(&inputs, page_rows).map_err(arrow_error)
}

async fn transform_blocks(
    transform: &dyn BlockTransform,
    blocks: &[RecordBatch],
) -> Result<Vec<Vec<RecordBatch>>, HandlerError> {
    let mut outputs: Vec<Vec<RecordBatch>> = vec![Vec::new(); transform.outputs().len()];
    for block in blocks {
        for output in transform.transform(block).await? {
            outputs[output.output_index].push(output.batch);
        }
    }
    Ok(outputs)
}

fn output_index(transform: &dyn BlockTransform, table: &str) -> Result<usize, HandlerError> {
    match transform
        .outputs()
        .iter()
        .position(|output| output == table)
    {
        Some(index) => Ok(index),
        None => Err(compare_error(format!(
            "the transform has no output for '{table}'"
        ))),
    }
}

fn keep_live_edges(batches: &mut Vec<RecordBatch>) -> Result<(), HandlerError> {
    let mut live = Vec::new();
    for batch in batches.drain(..) {
        let deleted = boolean_column(&batch, DELETED_COLUMN)?;
        if deleted.true_count() == 0 {
            live.push(batch);
            continue;
        }
        let not_deleted = arrow::compute::not(&deleted).map_err(arrow_error)?;
        let filtered = filter_record_batch(&batch, &not_deleted).map_err(arrow_error)?;
        if filtered.num_rows() > 0 {
            live.push(filtered);
        }
    }
    *batches = live;
    Ok(())
}

fn drop_edges_in(
    batch: &RecordBatch,
    live_edges: &HashSet<EdgeKey>,
) -> Result<RecordBatch, HandlerError> {
    let mut keep = Vec::new();
    for key in edge_keys(batch)? {
        keep.push(!live_edges.contains(&key));
    }
    filter_record_batch(batch, &BooleanArray::from(keep)).map_err(arrow_error)
}

fn node_keys(block: &RecordBatch) -> Result<Vec<NodeKey>, HandlerError> {
    let paths = string_column(block, TRAVERSAL_PATH_COLUMN)?;
    let ids = int64_column(block, DEFAULT_PRIMARY_KEY)?;
    let mut keys = Vec::new();
    for row in 0..block.num_rows() {
        keys.push(NodeKey {
            traversal_path: paths.value(row).to_string(),
            id: ids.value(row),
        });
    }
    Ok(keys)
}

fn edge_keys(batch: &RecordBatch) -> Result<Vec<EdgeKey>, HandlerError> {
    let [path, kind, source_id, source_kind, target_id, target_kind] = EDGE_KEY_COLUMNS;
    let paths = string_column(batch, path)?;
    let kinds = string_column(batch, kind)?;
    let source_ids = int64_column(batch, source_id)?;
    let source_kinds = string_column(batch, source_kind)?;
    let target_ids = int64_column(batch, target_id)?;
    let target_kinds = string_column(batch, target_kind)?;

    let mut keys = Vec::new();
    for row in 0..batch.num_rows() {
        keys.push(EdgeKey {
            traversal_path: paths.value(row).to_string(),
            relationship_kind: kinds.value(row).to_string(),
            source_id: source_ids.value(row),
            source_kind: source_kinds.value(row).to_string(),
            target_id: target_ids.value(row),
            target_kind: target_kinds.value(row).to_string(),
        });
    }
    Ok(keys)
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
        None => Err(compare_error(format!("block has no column '{column}'"))),
    }
}

fn arrow_error(err: arrow::error::ArrowError) -> HandlerError {
    compare_error(err.to_string())
}

fn compare_error(message: String) -> HandlerError {
    HandlerError::Processing(format!("comparing with the previous rows: {message}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        Array, BooleanArray, Int64Array, StringArray, TimestampMicrosecondArray, UInt32Array,
    };
    use arrow::datatypes::{Field, Schema, TimeUnit};
    use async_trait::async_trait;
    use futures::stream;

    use super::*;
    use crate::modules::sdlc::datalake::{DatalakeError, RecordBatchStream};
    use crate::modules::sdlc::test_helpers::{EmptyDatalake, FailingDatalake};
    use crate::modules::sdlc::transform::TableBatch;

    const NODE_TABLE: &str = "gl_job";
    const EDGE_TABLE: &str = "gl_ci_edge";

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

    struct JobRunsOnRunner {
        outputs: Vec<String>,
    }

    #[async_trait]
    impl BlockTransform for JobRunsOnRunner {
        fn name(&self) -> &str {
            "Job"
        }

        fn outputs(&self) -> &[String] {
            &self.outputs
        }

        async fn transform(&self, block: &RecordBatch) -> Result<Vec<TableBatch>, HandlerError> {
            let paths = string_column(block, "traversal_path")?;
            let ids = int64_column(block, "id")?;
            let runners = int64_column(block, "runner_id")?;
            let deleted = boolean_column(block, "_deleted")?;
            let versions = block.column_by_name("_version").expect("version").clone();

            let mut rows = Vec::new();
            for row in 0..block.num_rows() {
                if runners.is_valid(row) {
                    rows.push(row as u32);
                }
            }
            let take = UInt32Array::from(rows.clone());
            let pick = |array: &dyn Array| arrow::compute::take(array, &take, None).expect("take");

            let edge_schema = Schema::new(vec![
                Field::new("traversal_path", DataType::Utf8, true),
                Field::new("relationship_kind", DataType::Utf8, false),
                Field::new("source_id", DataType::Int64, true),
                Field::new("source_kind", DataType::Utf8, false),
                Field::new("target_id", DataType::Int64, true),
                Field::new("target_kind", DataType::Utf8, false),
                Field::new("_version", versions.data_type().clone(), true),
                Field::new("_deleted", DataType::Boolean, true),
            ]);
            let edges = RecordBatch::try_new(
                Arc::new(edge_schema),
                vec![
                    pick(&paths),
                    Arc::new(StringArray::from(vec!["RUNS_ON"; rows.len()])),
                    pick(&ids),
                    Arc::new(StringArray::from(vec!["Job"; rows.len()])),
                    pick(&runners),
                    Arc::new(StringArray::from(vec!["Runner"; rows.len()])),
                    pick(versions.as_ref()),
                    pick(&deleted),
                ],
            )
            .expect("valid edge batch");

            Ok(vec![
                TableBatch {
                    output_index: 0,
                    batch: block.clone(),
                },
                TableBatch {
                    output_index: 1,
                    batch: edges,
                },
            ])
        }
    }

    fn transform() -> JobRunsOnRunner {
        JobRunsOnRunner {
            outputs: vec![NODE_TABLE.to_string(), EDGE_TABLE.to_string()],
        }
    }

    fn previous_rows() -> PreviousRows {
        PreviousRows::new(
            NODE_TABLE,
            &[StoredColumn {
                source: "runner_id".to_string(),
                stored: "runner_id".to_string(),
            }],
        )
    }

    struct JobRow {
        id: i64,
        runner_id: Option<i64>,
        version: i64,
        deleted: bool,
    }

    fn live(id: i64, runner_id: i64, version: i64) -> JobRow {
        JobRow {
            id,
            runner_id: Some(runner_id),
            version,
            deleted: false,
        }
    }

    fn delete_with_only_the_key(id: i64, version: i64) -> JobRow {
        JobRow {
            id,
            runner_id: None,
            version,
            deleted: true,
        }
    }

    fn page(rows: &[JobRow]) -> Vec<RecordBatch> {
        let schema = Schema::new(vec![
            Field::new("traversal_path", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("runner_id", DataType::Int64, true),
            Field::new(
                "_version",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("_deleted", DataType::Boolean, false),
        ]);
        let block = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(vec!["1/100/7/"; rows.len()])),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
                Arc::new(StringArray::from(vec!["compile"; rows.len()])),
                Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.runner_id))),
                Arc::new(
                    TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.version))
                        .with_timezone("UTC"),
                ),
                Arc::new(BooleanArray::from_iter(
                    rows.iter().map(|r| Some(r.deleted)),
                )),
            ],
        )
        .expect("valid page block");
        vec![block]
    }

    fn graph_row(id: i64, runner_id: i64) -> GraphRows {
        let schema = Schema::new(vec![
            Field::new("traversal_path", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("runner_id", DataType::Int64, true),
        ]);
        let block = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(vec!["1/100/7/"])),
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(Int64Array::from(vec![Some(runner_id)])),
            ],
        )
        .expect("valid graph block");
        GraphRows(vec![block])
    }

    fn written_edges(compared: &ComparedPage) -> Vec<(i64, i64, i64, bool)> {
        let mut edges = Vec::new();
        for batch in &compared.outputs[1] {
            let sources = int64_column(batch, "source_id").expect("source_id");
            let targets = int64_column(batch, "target_id").expect("target_id");
            let versions = int64_column(batch, "_version").expect("_version");
            let deleted = boolean_column(batch, "_deleted").expect("_deleted");
            for row in 0..batch.num_rows() {
                edges.push((
                    sources.value(row),
                    targets.value(row),
                    versions.value(row),
                    deleted.value(row),
                ));
            }
        }
        edges.sort();
        edges
    }

    fn written_nodes(compared: &ComparedPage) -> usize {
        compared.outputs[0].iter().map(RecordBatch::num_rows).sum()
    }

    #[tokio::test]
    async fn an_update_that_changes_the_runner_tombstones_the_edge_to_the_old_runner() {
        let compared = previous_rows()
            .compare_page(&graph_row(5, 9), &transform(), page(&[live(5, 10, 30)]))
            .await
            .expect("compares the page");

        assert_eq!(
            written_edges(&compared),
            [(5, 9, 30, true), (5, 10, 30, false)]
        );
        assert_eq!((compared.previous_rows, compared.stale_edges), (1, 1));
    }

    #[tokio::test]
    async fn a_delete_with_only_the_key_tombstones_the_edges_of_the_previous_row() {
        let compared = previous_rows()
            .compare_page(
                &graph_row(5, 9),
                &transform(),
                page(&[delete_with_only_the_key(5, 30)]),
            )
            .await
            .expect("compares the page");

        assert_eq!(written_edges(&compared), [(5, 9, 30, true)]);
        assert_eq!(written_nodes(&compared), 1);
    }

    #[tokio::test]
    async fn a_delete_row_that_still_has_its_columns_tombstones_its_edges() {
        let delete = JobRow {
            deleted: true,
            ..live(5, 9, 30)
        };

        let compared = previous_rows()
            .compare_page(&graph_row(5, 9), &transform(), page(&[delete]))
            .await
            .expect("compares the page");

        assert_eq!(written_edges(&compared), [(5, 9, 30, true)]);
    }

    #[tokio::test]
    async fn an_unchanged_row_writes_no_tombstone() {
        let compared = previous_rows()
            .compare_page(&graph_row(5, 9), &transform(), page(&[live(5, 9, 30)]))
            .await
            .expect("compares the page");

        assert_eq!(written_edges(&compared), [(5, 9, 30, false)]);
        assert_eq!(compared.stale_edges, 0);
    }

    #[tokio::test]
    async fn only_the_newest_row_of_a_key_on_the_page_is_written() {
        let compared = previous_rows()
            .compare_page(
                &EmptyDatalake,
                &transform(),
                page(&[live(5, 8, 10), live(5, 10, 20), live(6, 8, 10)]),
            )
            .await
            .expect("compares the page");

        assert_eq!(
            written_edges(&compared),
            [(5, 10, 20, false), (6, 8, 10, false)]
        );
        assert_eq!(written_nodes(&compared), 2);
    }

    #[tokio::test]
    async fn a_failed_graph_read_fails_the_page() {
        let result = previous_rows()
            .compare_page(&FailingDatalake, &transform(), page(&[live(5, 10, 30)]))
            .await;

        assert!(result.is_err());
    }
}
