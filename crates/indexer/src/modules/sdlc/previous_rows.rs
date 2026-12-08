use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, new_null_array};
use arrow::compute::kernels::boolean::or;
use arrow::compute::kernels::cmp::distinct;
use arrow::compute::{cast, concat_batches, filter_record_batch, interleave};
use arrow::datatypes::{DataType, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use arrow::row::{OwnedRow, RowConverter, SortField};
use ontology::constants::{
    DEFAULT_PRIMARY_KEY, DELETED_COLUMN, TRAVERSAL_PATH_COLUMN, VERSION_COLUMN,
};
use ontology::{EdgeMapping, NodeEntity, NodeRefKind, OntologyError};
use orbit_migrations::version::{SCHEMA_VERSION, prefixed_table_name};
use orbit_utils::strings::quote_ident;
use serde_json::json;

use super::datalake::DatalakeQuery;
use super::transform::{BlockTransform, transform_blocks};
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

const NODE_KEY: [(&str, DataType); 2] = [
    (TRAVERSAL_PATH_COLUMN, DataType::Utf8),
    (DEFAULT_PRIMARY_KEY, DataType::Int64),
];

const EDGE_KEY: [(&str, DataType); 6] = [
    (TRAVERSAL_PATH_COLUMN, DataType::Utf8),
    ("relationship_kind", DataType::Utf8),
    ("source_id", DataType::Int64),
    ("source_kind", DataType::Utf8),
    ("target_id", DataType::Int64),
    ("target_kind", DataType::Utf8),
];

#[derive(Debug, Clone)]
pub(in crate::modules::sdlc) struct PreviousRows {
    pub node_table: String,
    sql: String,
}

pub(in crate::modules::sdlc) struct ComparedPage {
    pub outputs: Vec<Vec<RecordBatch>>,
    pub previous_rows: usize,
    pub stale_edges: usize,
}

impl PreviousRows {
    pub fn for_node(
        node: &NodeEntity,
        edges: &[EdgeMapping],
    ) -> Result<Option<Self>, OntologyError> {
        if edges.is_empty() {
            return Ok(None);
        }
        let mut sources = BTreeSet::new();
        for endpoint in edges.iter().flat_map(|edge| [&edge.source, &edge.target]) {
            sources.insert(endpoint.field.as_str());
            if let NodeRefKind::Derived { column, .. } = &endpoint.kind {
                sources.insert(column.as_str());
            }
        }
        sources.remove(DEFAULT_PRIMARY_KEY);

        let mut selected = Vec::new();
        for source in sources {
            let Some(field) = node
                .fields
                .iter()
                .find(|field| field.column_name() == Some(source))
            else {
                return Err(OntologyError::Validation(format!(
                    "node '{}' edges read '{source}', which the node table does not store",
                    node.name
                )));
            };
            selected.push(format!(
                "{} AS {}",
                quote_ident(&field.name),
                quote_ident(source)
            ));
        }

        let node_table = prefixed_table_name(&node.destination_table, *SCHEMA_VERSION);
        let sql = PREVIOUS_ROWS_SQL
            .replace("{table}", &node_table)
            .replace("{columns}", &selected.join(", "));
        Ok(Some(Self { node_table, sql }))
    }

    pub async fn compare_page(
        &self,
        graph: &dyn DatalakeQuery,
        transform: &dyn BlockTransform,
        blocks: Vec<RecordBatch>,
    ) -> Result<ComparedPage, HandlerError> {
        let rows = keep_newest_row_per_key(blocks)?;
        let node_output = transform
            .outputs()
            .iter()
            .position(|output| *output == self.node_table)
            .ok_or_else(|| compare_error(format!("no output for '{}'", self.node_table)))?;

        let (mut outputs, previous) = tokio::try_join!(
            transform_blocks(transform, &rows),
            self.read_previous_rows(graph, &rows),
        )?;
        let Some(previous) = previous else {
            return Ok(ComparedPage {
                outputs,
                previous_rows: 0,
                stale_edges: 0,
            });
        };

        let mut page_edges = HashSet::new();
        for (_, batch) in edge_batches(&outputs, node_output) {
            page_edges.extend(keys(batch, &EDGE_KEY)?);
        }

        let page_rows = page_rows_of(&previous, &rows)?;
        let changed = edge_columns_changed(&previous, &rows, &page_rows)?;
        let changed_rows: Vec<(usize, usize)> = page_rows
            .iter()
            .zip(changed.iter())
            .filter_map(|(row, changed)| changed.unwrap_or(false).then_some(*row))
            .collect();
        let replayed = filter_record_batch(&previous, &changed).map_err(arrow_error)?;
        let mut stale_edges = 0;
        if replayed.num_rows() > 0 {
            let tombstones = shape_as_page_tombstones(&replayed, &rows, &changed_rows)?;
            let old_outputs = transform_blocks(transform, &[tombstones]).await?;
            let mut stale = Vec::new();
            for (index, batch) in edge_batches(&old_outputs, node_output) {
                let keep: BooleanArray = keys(batch, &EDGE_KEY)?
                    .into_iter()
                    .map(|key| Some(!page_edges.contains(&key)))
                    .collect();
                let batch = filter_record_batch(batch, &keep).map_err(arrow_error)?;
                stale_edges += batch.num_rows();
                stale.push((index, batch));
            }
            for (index, batch) in stale {
                outputs[index].push(batch);
            }
        }

        Ok(ComparedPage {
            outputs,
            previous_rows: previous.num_rows(),
            stale_edges,
        })
    }

    async fn read_previous_rows(
        &self,
        graph: &dyn DatalakeQuery,
        rows: &[RecordBatch],
    ) -> Result<Option<RecordBatch>, HandlerError> {
        let mut paths = Vec::new();
        let mut ids = Vec::new();
        for block in rows {
            let path = cast(
                column_array(block, TRAVERSAL_PATH_COLUMN)?.as_ref(),
                &DataType::Utf8,
            )
            .map_err(arrow_error)?;
            let id = cast(
                column_array(block, DEFAULT_PRIMARY_KEY)?.as_ref(),
                &DataType::Int64,
            )
            .map_err(arrow_error)?;
            paths.extend(
                path.as_string::<i32>()
                    .iter()
                    .map(|path| path.unwrap_or_default().to_string()),
            );
            ids.extend(id.as_primitive::<Int64Type>().values().iter().copied());
        }

        let mut previous = Vec::new();
        for (paths, ids) in paths
            .chunks(KEYS_PER_GRAPH_READ)
            .zip(ids.chunks(KEYS_PER_GRAPH_READ))
        {
            let found = graph
                .query_batches(&self.sql, json!({ "paths": paths, "ids": ids }), None)
                .await
                .map_err(|err| compare_error(format!("reading the previous rows: {err}")))?;
            previous.extend(found);
        }

        let Some(schema) = previous.first().map(RecordBatch::schema) else {
            return Ok(None);
        };
        concat_batches(&schema, &previous)
            .map(Some)
            .map_err(arrow_error)
    }
}

fn edge_batches(
    outputs: &[Vec<RecordBatch>],
    node_output: usize,
) -> impl Iterator<Item = (usize, &RecordBatch)> {
    outputs
        .iter()
        .enumerate()
        .filter(move |(index, _)| *index != node_output)
        .flat_map(|(index, batches)| batches.iter().map(move |batch| (index, batch)))
}

fn keep_newest_row_per_key(blocks: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, HandlerError> {
    let mut newest: HashMap<OwnedRow, (i64, usize, usize)> = HashMap::new();
    for (block_index, block) in blocks.iter().enumerate() {
        let versions = cast(
            column_array(block, VERSION_COLUMN)?.as_ref(),
            &DataType::Int64,
        )
        .map_err(arrow_error)?;
        let versions = versions.as_primitive::<Int64Type>();
        for (row, key) in keys(block, &NODE_KEY)?.into_iter().enumerate() {
            let version = versions.value(row);
            if newest.get(&key).is_none_or(|known| known.0 <= version) {
                newest.insert(key, (version, block_index, row));
            }
        }
    }

    let mut keep: Vec<Vec<bool>> = blocks
        .iter()
        .map(|block| vec![false; block.num_rows()])
        .collect();
    for (_, block, row) in newest.into_values() {
        keep[block][row] = true;
    }
    let mut kept = Vec::new();
    for (block, mask) in blocks.iter().zip(keep) {
        let filtered =
            filter_record_batch(block, &BooleanArray::from(mask)).map_err(arrow_error)?;
        if filtered.num_rows() > 0 {
            kept.push(filtered);
        }
    }
    Ok(kept)
}

fn edge_columns_changed(
    previous: &RecordBatch,
    rows: &[RecordBatch],
    page_rows: &[(usize, usize)],
) -> Result<BooleanArray, HandlerError> {
    let deleted = page_column_for(rows, DELETED_COLUMN, page_rows)?;
    let mut changed = cast(deleted.as_ref(), &DataType::Boolean)
        .map_err(arrow_error)?
        .as_boolean()
        .clone();
    for field in previous.schema().fields() {
        let name = field.name();
        if name == TRAVERSAL_PATH_COLUMN || name == DEFAULT_PRIMARY_KEY {
            continue;
        }
        let page_column = page_column_for(rows, name, page_rows)?;
        let previous_column = cast(
            column_array(previous, name)?.as_ref(),
            page_column.data_type(),
        )
        .map_err(arrow_error)?;
        let differs = distinct(&previous_column, &page_column).map_err(arrow_error)?;
        changed = or(&changed, &differs).map_err(arrow_error)?;
    }
    Ok(changed)
}

fn shape_as_page_tombstones(
    replayed: &RecordBatch,
    rows: &[RecordBatch],
    page_rows: &[(usize, usize)],
) -> Result<RecordBatch, HandlerError> {
    let Some(page_schema) = rows.first().map(RecordBatch::schema) else {
        return Err(compare_error("the page has no rows".to_string()));
    };
    let count = replayed.num_rows();
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for field in page_schema.fields() {
        let page_type = field.data_type();
        let array = if field.name() == VERSION_COLUMN {
            page_column_for(rows, VERSION_COLUMN, page_rows)?
        } else if field.name() == DELETED_COLUMN {
            cast(&BooleanArray::from(vec![true; count]), page_type).map_err(arrow_error)?
        } else if let Some(column) = replayed.column_by_name(field.name()) {
            cast(column.as_ref(), page_type).map_err(arrow_error)?
        } else {
            new_null_array(page_type, count)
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
        for (row, key) in keys(page_block, &NODE_KEY)?.into_iter().enumerate() {
            locations.insert(key, (block, row));
        }
    }
    keys(previous, &NODE_KEY)?
        .iter()
        .map(|key| {
            locations.get(key).copied().ok_or_else(|| {
                compare_error("the graph returned a key that is not on the page".to_string())
            })
        })
        .collect()
}

fn page_column_for(
    rows: &[RecordBatch],
    column: &str,
    page_rows: &[(usize, usize)],
) -> Result<ArrayRef, HandlerError> {
    let arrays = rows
        .iter()
        .map(|block| column_array(block, column))
        .collect::<Result<Vec<_>, _>>()?;
    let inputs: Vec<&dyn Array> = arrays.iter().map(AsRef::as_ref).collect();
    interleave(&inputs, page_rows).map_err(arrow_error)
}

fn keys(batch: &RecordBatch, columns: &[(&str, DataType)]) -> Result<Vec<OwnedRow>, HandlerError> {
    let arrays = columns
        .iter()
        .map(|(name, data_type)| {
            cast(column_array(batch, name)?.as_ref(), data_type).map_err(arrow_error)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let converter = RowConverter::new(
        columns
            .iter()
            .map(|(_, data_type)| SortField::new(data_type.clone()))
            .collect(),
    )
    .map_err(arrow_error)?;
    let rows = converter.convert_columns(&arrays).map_err(arrow_error)?;
    Ok(rows.iter().map(|row| row.owned()).collect())
}

fn column_array(block: &RecordBatch, column: &str) -> Result<ArrayRef, HandlerError> {
    block
        .column_by_name(column)
        .cloned()
        .ok_or_else(|| compare_error(format!("block has no column '{column}'")))
}

fn arrow_error(err: arrow::error::ArrowError) -> HandlerError {
    compare_error(err.to_string())
}

fn compare_error(message: String) -> HandlerError {
    HandlerError::Processing(format!("comparing with the previous rows: {message}"))
}
