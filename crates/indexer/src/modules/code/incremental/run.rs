use std::sync::Arc;

use code_graph::v2::error::CodeGraphError;
use code_graph::v2::pipeline::{PhaseTimings, PipelineStats};
use code_graph::v2::{OnBatch, SinkError};

use super::super::pipeline::IndexingReport;
use super::super::{arrow_converter::IndexerEnvelope, config::CodeTableNames};
use super::{Options, Repository};

pub(in crate::modules::code) fn run(
    _repository: Repository,
    _options: Options,
    _envelope: IndexerEnvelope,
    _ontology: Arc<ontology::Ontology>,
    _tables: Arc<CodeTableNames>,
    _on_batch: Arc<OnBatch>,
) -> Result<IndexingReport, SinkError> {
    let message = match code_graph_incremental::plan() {
        Ok(_) => "incremental indexer integration lands in follow-up MR".to_owned(),
        Err(error) => error.to_string(),
    };
    Ok(IndexingReport {
        stats: PipelineStats {
            files_discovered: 0,
            bytes_discovered: 0,
            files_parsed: 0,
            files_skipped: 0,
            files_indexed: 0,
            directories_indexed: 0,
            definitions_count: 0,
            imports_count: 0,
            edges_count: 0,
            references_count: 0,
            slowest_files: Vec::new(),
            language_timings: Vec::new(),
            phase_timings: PhaseTimings::default(),
        },
        errors: vec![
            CodeGraphError::Internal {
                context: "incremental".into(),
                message,
            }
            .into(),
        ],
        skipped: Vec::new(),
        limited: Vec::new(),
        faults: Vec::new(),
    })
}
