use arrow::datatypes::Int64Type;
use arrow::record_batch::RecordBatch;
use code_graph::v2::pipeline::PipelineStats;
use code_graph::v2::{OnBatch, SinkError};
use code_graph_incremental::Envelope;
use code_graph_incremental::backend::tables::{self, Scope, Tables};
use ontology::Ontology;
use orbit_arrow::{ArrowUtils, AsRecordBatch, BatchBuilder};
use rustc_hash::FxHashMap;
use tree_vm_next::{SstStore, TreeMeta};

use super::super::arrow_converter::{
    IndexerEdgeRow, IndexerEnvelope, build_tag_properties, compute_branch_id, convert_branch_row,
    edge_specs, entity_specs, route_edges,
};
use super::super::config::CodeTableNames;

enum StreamErr {
    Export(code_graph_incremental::Error),
    Sink(SinkError),
}

impl From<code_graph_incremental::Error> for StreamErr {
    fn from(error: code_graph_incremental::Error) -> Self {
        Self::Export(error)
    }
}

impl From<SinkError> for StreamErr {
    fn from(error: SinkError) -> Self {
        Self::Sink(error)
    }
}

impl From<arrow::error::ArrowError> for StreamErr {
    fn from(error: arrow::error::ArrowError) -> Self {
        Self::Sink(SinkError::from(error))
    }
}

fn text(batch: &RecordBatch, column: &str, row: usize) -> Result<String, SinkError> {
    let array = batch
        .column_by_name(column)
        .ok_or_else(|| SinkError(format!("missing {column} at row {row}")))?;
    arrow::util::display::array_value_to_string(array.as_ref(), row).map_err(SinkError::from)
}

fn id(batch: &RecordBatch, column: &str, row: usize) -> Result<i64, SinkError> {
    ArrowUtils::get_column::<Int64Type>(batch, column, row)
        .ok_or_else(|| SinkError(format!("missing {column} at row {row}")))
}

pub(super) struct Output<'a> {
    envelope: &'a IndexerEnvelope,
    ontology: &'a Ontology,
    pub(super) batch_bytes: usize,
}

impl<'a> Output<'a> {
    pub fn new(envelope: &'a IndexerEnvelope, ontology: &'a Ontology) -> Self {
        Self {
            envelope,
            ontology,
            batch_bytes: orbit_arrow::BATCH_BYTES,
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "streaming export receives session, tables, sink, stats, and cancellation"
    )]
    pub fn export(
        &self,
        store: &SstStore,
        items: &[TreeMeta],
        export_tables: &Tables,
        export_env: &Envelope<'_>,
        table_names: &CodeTableNames,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
        stats: &mut PipelineStats,
        on_batch: &OnBatch,
    ) -> Result<Result<(), code_graph_incremental::Error>, SinkError> {
        let properties = build_tag_properties(self.ontology);
        let branch_id = compute_branch_id(self.envelope.project_id, &self.envelope.branch);
        let branch_tags: Vec<_> = properties
            .get("Branch")
            .into_iter()
            .flatten()
            .map(|(key, _)| format!("{key}:true"))
            .collect();
        let dir_table = self
            .ontology
            .table_name("Directory")
            .map_err(|e| SinkError(e.to_string()))?;
        let file_table = self
            .ontology
            .table_name("File")
            .map_err(|e| SinkError(e.to_string()))?;
        let def_table = self
            .ontology
            .table_name("Definition")
            .map_err(|e| SinkError(e.to_string()))?;
        let import_table = self
            .ontology
            .table_name("ImportedSymbol")
            .map_err(|e| SinkError(e.to_string()))?;
        let edge_table = self.ontology.edge_table();

        let mut tags: FxHashMap<i64, Vec<String>> = FxHashMap::default();
        let mut structure: Vec<(i64, &'static str, String)> = Vec::new();
        let mut edges = BatchBuilder::new(&edge_specs(self.ontology), 0)?;
        let mut emitted_header = false;
        let empty_tags = Vec::new();

        let send = |table: &str, batch: RecordBatch| -> Result<(), StreamErr> {
            if cancelled() {
                return Err(StreamErr::Sink(SinkError("indexing cancelled".into())));
            }
            on_batch(table, batch).map_err(StreamErr::Sink)
        };

        let flush_edges = |edges: &mut BatchBuilder,
                           limit: usize,
                           stats: &mut PipelineStats|
         -> Result<(), StreamErr> {
            let Some(batch) = edges.take_if_over(limit)? else {
                return Ok(());
            };
            stats.edges_count += batch.num_rows();
            for (table, part) in route_edges(batch, table_names)? {
                send(&table, part)?;
            }
            Ok(())
        };

        let write_edge = |edges: &mut BatchBuilder,
                          tags: &FxHashMap<i64, Vec<String>>,
                          stats: &mut PipelineStats,
                          source_id: i64,
                          target_id: i64,
                          edge_kind: &str,
                          source_kind: &str,
                          target_kind: &str|
         -> Result<(), StreamErr> {
            let source_tags = if source_kind == "Branch" {
                &branch_tags
            } else {
                tags.get(&source_id).unwrap_or(&empty_tags)
            };
            let target_tags = if target_kind == "Branch" {
                &branch_tags
            } else {
                tags.get(&target_id).unwrap_or(&empty_tags)
            };
            IndexerEdgeRow {
                env: self.envelope,
                source_id,
                target_id,
                edge_kind,
                source_node_kind: source_kind,
                target_node_kind: target_kind,
                source_tags,
                target_tags,
            }
            .write_row(edges, &())?;
            flush_edges(edges, self.batch_bytes, stats)
        };

        let emit_header = |emitted: &mut bool,
                           structure: &mut Vec<(i64, &'static str, String)>,
                           tags: &FxHashMap<i64, Vec<String>>,
                           edges: &mut BatchBuilder,
                           stats: &mut PipelineStats|
         -> Result<(), StreamErr> {
            if *emitted {
                return Ok(());
            }
            *emitted = true;
            let branch = convert_branch_row(self.envelope, &entity_specs(self.ontology, "Branch"))?;
            send(&table_names.branch, branch)?;
            write_edge(
                edges,
                tags,
                stats,
                branch_id,
                self.envelope.project_id,
                "IN_PROJECT",
                "Branch",
                "Project",
            )?;
            write_edge(
                edges,
                tags,
                stats,
                self.envelope.project_id,
                branch_id,
                "CONTAINS",
                "Project",
                "Branch",
            )?;
            for (item_id, kind, path) in structure.drain(..) {
                write_edge(
                    edges,
                    tags,
                    stats,
                    item_id,
                    branch_id,
                    "ON_BRANCH",
                    kind,
                    "Branch",
                )?;
                if path != "." && !path.contains('/') {
                    write_edge(
                        edges, tags, stats, branch_id, item_id, "CONTAINS", "Branch", kind,
                    )?;
                }
            }
            Ok(())
        };

        let streamed = tables::export_store_each(
            store,
            items,
            export_tables,
            export_env,
            &Scope::all(),
            |table, batch| -> Result<(), StreamErr> {
                if table == edge_table {
                    emit_header(
                        &mut emitted_header,
                        &mut structure,
                        &tags,
                        &mut edges,
                        stats,
                    )?;
                    for row in 0..batch.num_rows() {
                        let target = id(&batch, "target_id", row)?;
                        let kind = text(&batch, "relationship_kind", row)?;
                        write_edge(
                            &mut edges,
                            &tags,
                            stats,
                            id(&batch, "source_id", row)?,
                            target,
                            &kind,
                            &text(&batch, "source_kind", row)?,
                            &text(&batch, "target_kind", row)?,
                        )?;
                    }
                    return Ok(());
                }
                let (kind, dest) = if table == dir_table {
                    stats.directories_indexed += batch.num_rows();
                    ("Directory", table_names.directory.as_str())
                } else if table == file_table {
                    stats.files_indexed += batch.num_rows();
                    ("File", table_names.file.as_str())
                } else if table == def_table {
                    stats.definitions_count += batch.num_rows();
                    ("Definition", table_names.definition.as_str())
                } else if table == import_table {
                    stats.imports_count += batch.num_rows();
                    ("ImportedSymbol", table_names.imported_symbol.as_str())
                } else {
                    return Ok(());
                };
                for row in 0..batch.num_rows() {
                    let row_id = id(&batch, "id", row)?;
                    let row_tags = properties
                        .get(kind)
                        .into_iter()
                        .flatten()
                        .map(|(key, property)| {
                            text(&batch, property, row).map(|value| format!("{key}:{value}"))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    tags.insert(row_id, row_tags);
                    if matches!(kind, "Directory" | "File") {
                        structure.push((row_id, kind, text(&batch, "path", row)?));
                    }
                }
                send(dest, batch)
            },
        );

        match streamed {
            Ok(()) => {}
            Err(StreamErr::Export(error)) => return Ok(Err(error)),
            Err(StreamErr::Sink(error)) => return Err(error),
        }

        match emit_header(
            &mut emitted_header,
            &mut structure,
            &tags,
            &mut edges,
            stats,
        )
        .and_then(|()| {
            let final_edges = edges.finish()?;
            stats.edges_count += final_edges.num_rows();
            for (table, part) in route_edges(final_edges, table_names)? {
                send(&table, part)?;
            }
            Ok(())
        }) {
            Ok(()) => Ok(Ok(())),
            Err(StreamErr::Export(error)) => Ok(Err(error)),
            Err(StreamErr::Sink(error)) => Err(error),
        }
    }
}
