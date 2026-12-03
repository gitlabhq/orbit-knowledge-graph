use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustc_hash::{FxHashMap, FxHashSet};

use super::super::pipeline::IndexingReport;
use code_graph::v2::pipeline::{FileTimingEntry, LanguageTimings};
use code_graph::v2::{OnBatch, SinkError};
use code_graph_incremental::driver;
use code_graph_incremental::language::Language;
use code_graph_incremental::{Envelope, Error, Scalar, backend::tables::ExportConfig};

use super::super::{
    arrow_converter::{IndexerEnvelope, route_graph},
    config::CodeTableNames,
};
use super::{Repository, output::Output};

pub(in crate::modules::code) fn run(
    repository: Repository,
    mut options: driver::Options,
    envelope: IndexerEnvelope,
    ontology: Arc<ontology::Ontology>,
    tables: Arc<CodeTableNames>,
    on_batch: Arc<OnBatch>,
) -> Result<IndexingReport, SinkError> {
    use code_graph::v2::error::{CodeGraphError, FaultedFile, FileFault};
    use code_graph::v2::pipeline::{PhaseTimings, PipelineStats};
    let started = std::time::Instant::now();
    let dropped = repository.usage().dropped_listed;
    if dropped > 0 {
        orbit_log_fields::warn!(
            safe(SKIPPED_COUNT) = dropped,
            safe(REASON) = "file_limit",
            "listed-only files past the repository file limit have no File row"
        );
    }
    let stats = PipelineStats {
        files_discovered: repository.usage().files + dropped,
        bytes_discovered: repository.usage().bytes,
        files_parsed: driver::candidates(
            &repository,
            &code_graph_incremental::language::routing(&[]),
            options.limits.max_inputs,
        )
        .count(),
        files_skipped: repository
            .files()
            .filter(|file| matches!(file.decision(), orbit_utils::vfs::Decision::List(_)))
            .count()
            + dropped,
        files_indexed: 0,
        directories_indexed: 0,
        definitions_count: 0,
        imports_count: 0,
        edges_count: 0,
        references_count: 0,
        slowest_files: Vec::new(),
        language_timings: Vec::new(),
        phase_timings: PhaseTimings::default(),
    };
    let mut output = Output::new(&envelope, &ontology);
    output.batch_bytes = options.batch_bytes;
    let cancelled = options.cancelled.clone();
    let mut export_config = ExportConfig::default();
    for name in ontology.local_entity_names() {
        let table = ontology
            .table_name(name)
            .map_err(|error| SinkError(error.to_string()))?;
        export_config.schemas.insert(
            table.to_owned(),
            super::super::arrow_converter::entity_specs(&ontology, name),
        );
    }
    let sizes: FxHashMap<String, u64> = (repository.files())
        .map(|file| (file.path.to_string(), file.size))
        .collect();
    let observed = Arc::new(Observed {
        inner: options.observer.clone(),
        stops: Mutex::default(),
        elapsed: Mutex::default(),
    });
    options.observer = observed.clone();
    let indexed = std::sync::Mutex::new(stats);
    let sink_failed = std::sync::atomic::AtomicBool::new(false);
    let report = driver::repository(
        repository,
        options,
        &Envelope::new([
            ("project_id", Scalar::Int(envelope.project_id)),
            ("branch", Scalar::Str(&envelope.branch)),
            ("commit_sha", Scalar::Str(&envelope.commit_sha)),
            (
                "traversal_path",
                Scalar::Str(envelope.traversal_path.as_str()),
            ),
            ("_version", Scalar::Int(envelope.version_micros)),
            ("_deleted", Scalar::Bool(false)),
        ]),
        &ontology,
        &export_config,
        |batches| -> Result<(), SinkError> {
            for batches in output.convert(batches)? {
                {
                    #[expect(
                        clippy::expect_used,
                        reason = "mutex poisoning means another thread already panicked; propagating is intended"
                    )]
                    let mut stats = indexed.lock().expect("stats lock");
                    stats.files_indexed += batches.files.num_rows();
                    stats.directories_indexed += batches.directories.num_rows();
                    stats.definitions_count += batches.definitions.num_rows();
                    stats.imports_count += batches.imported_symbols.num_rows();
                    stats.edges_count += batches.edges.num_rows();
                }
                for (table, batch) in route_graph(batches, &tables)? {
                    if cancelled() {
                        return Err(SinkError("indexing cancelled".into()));
                    }
                    on_batch(&table, batch).inspect_err(|_| {
                        sink_failed.store(true, std::sync::atomic::Ordering::Relaxed)
                    })?;
                }
            }
            Ok(())
        },
    );
    #[expect(
        clippy::expect_used,
        reason = "mutex poisoning means another thread already panicked; propagating is intended"
    )]
    let mut stats = indexed.into_inner().expect("stats lock");
    let report = match report {
        Ok(report) => report,
        Err(error)
            if !cancelled()
                && (sink_failed.load(std::sync::atomic::Ordering::Relaxed)
                    || matches!(error, Error::Killed(_))) =>
        {
            return Err(SinkError(error.to_string()));
        }
        Err(error) => {
            let internal = |context: &str, message: String| {
                vec![
                    CodeGraphError::Internal {
                        context: context.into(),
                        message,
                    }
                    .into(),
                ]
            };
            let errors = match error {
                _ if cancelled() => Vec::new(),
                Error::Load(error) => internal("load", error.to_string()),
                error @ Error::Panic { .. } => internal("panic", error.to_string()),
                error => vec![
                    CodeGraphError::ArrowConversion {
                        message: error.to_string(),
                    }
                    .into(),
                ],
            };
            return Ok(IndexingReport {
                stats,
                errors,
                skipped: Vec::new(),
                limited: Vec::new(),
                faults: Vec::new(),
            });
        }
    };
    #[expect(
        clippy::expect_used,
        reason = "mutex poisoning means another thread already panicked; propagating is intended"
    )]
    let (stops, mut elapsed) = (
        std::mem::take(&mut *observed.stops.lock().expect("stops lock")),
        std::mem::take(&mut *observed.elapsed.lock().expect("timings lock")),
    );
    for failure in &report.failures {
        elapsed.remove(&failure.name);
    }
    stats.slowest_files = file_timings(elapsed, &sizes);
    stats.language_timings = language_timings(&stats.slowest_files);
    stats.slowest_files.truncate(SLOWEST_FILES);
    stats.phase_timings.total_ms = started.elapsed().as_secs_f64() * 1000.0;
    stats.phase_timings.language_processing_ms = stats.phase_timings.total_ms;
    let failed: FxHashSet<&str> = (report.failures.iter())
        .filter(|failure| failure.stop.is_some())
        .map(|failure| failure.name.as_str())
        .collect();
    let (scope_kills, cuts): (Vec<_>, Vec<_>) = (stops.into_iter())
        .filter(|(_, stop)| !stop.fatal || !failed.contains(stop.name.as_str()))
        .partition(|(_, stop)| stop.fatal);
    let unread = |failure: &tree_vm::ext::Failure| failure.reason == "fault_file_read";
    let to_skip =
        |(family, stop): (Option<String>, tree_vm::ext::Stop)| code_graph::v2::error::SkippedFile {
            family,
            ..skipped_file(&stop.label, stop.name.clone(), stop.to_string())
        };
    Ok(IndexingReport {
        stats,
        errors: Vec::new(),
        skipped: (report.failures.iter())
            .filter_map(|failure| Some((None, failure.stop.clone()?)))
            .chain(
                scope_kills
                    .into_iter()
                    .map(|(group, stop)| (Some(group), stop)),
            )
            .map(to_skip)
            .collect(),
        limited: (cuts.into_iter())
            .map(|(_, stop)| to_skip((None, stop)))
            .collect(),
        faults: (report.failures.into_iter())
            .filter(unread)
            .map(|failure| FaultedFile {
                path: failure.name,
                kind: FileFault::FileRead,
                detail: "source or manifest could not be read".into(),
            })
            .collect(),
    })
}

/// Collects stops and per-tree run time, forwarding every event to `inner`.
struct Observed {
    inner: Arc<dyn tree_vm::Observer>,
    stops: Mutex<Vec<(String, tree_vm::ext::Stop)>>,
    elapsed: Mutex<FxHashMap<String, Duration>>,
}

impl tree_vm::Observer for Observed {
    #[expect(
        clippy::expect_used,
        reason = "mutex poisoning means another thread already panicked; propagating is intended"
    )]
    fn on(&self, group: &str, event: tree_vm::Event<'_>) {
        match event {
            tree_vm::Event::Killed(stop) => {
                (self.stops.lock().expect("stops lock")).push((group.to_owned(), stop.clone()));
            }
            tree_vm::Event::Node { tree, elapsed, .. } if !tree.is_empty() => {
                *(self.elapsed.lock().expect("timings lock"))
                    .entry(tree.to_owned())
                    .or_default() += elapsed;
            }
            _ => {}
        }
        self.inner.on(group, event);
    }
}

fn skipped_file(label: &str, path: String, detail: String) -> code_graph::v2::error::SkippedFile {
    use code_graph::v2::error::{AbortPhase, FileSkip};
    let kind = match label {
        "resolve" if path.is_empty() => FileSkip::CrossFileTimeout,
        "resolve" => FileSkip::ResolveTimeout,
        "names" => FileSkip::TooManyNames,
        "parse" => FileSkip::Timeout(AbortPhase::Parse),
        "depth" => FileSkip::DeeplyNested,
        "stack" => FileSkip::StackLimit,
        "rewrite" => FileSkip::Timeout(AbortPhase::Walk),
        "link" => FileSkip::Timeout(AbortPhase::Ssa),
        "edges" => FileSkip::TooManyEdges,
        "set_bytes" => FileSkip::TooManyManifestBytes,
        "fqn" => FileSkip::FqnTruncated,
        _ => FileSkip::Timeout(AbortPhase::Sentinel),
    };
    code_graph::v2::error::SkippedFile {
        detail,
        family: None,
        path,
        kind,
    }
}

const SLOWEST_FILES: usize = 100;

fn file_timings(
    elapsed: FxHashMap<String, Duration>,
    sizes: &FxHashMap<String, u64>,
) -> Vec<FileTimingEntry> {
    let mut entries: Vec<_> = (elapsed.into_iter())
        .filter_map(|(path, elapsed)| {
            let parse_ms = elapsed.as_secs_f64() * 1000.0;
            Some(FileTimingEntry {
                language: Language::from_path(&path)?.name().to_owned(),
                size_bytes: sizes.get(&path).copied().unwrap_or_default(),
                parse_ms,
                resolve_ms: 0.0,
                total_ms: parse_ms,
                path,
            })
        })
        .collect();
    entries.sort_by(|a, b| b.total_ms.total_cmp(&a.total_ms));
    entries
}

fn language_timings(files: &[FileTimingEntry]) -> Vec<LanguageTimings> {
    let mut by_language: BTreeMap<&str, LanguageTimings> = BTreeMap::new();
    for file in files {
        let timing = by_language
            .entry(&file.language)
            .or_insert_with(|| LanguageTimings {
                language: file.language.clone(),
                ..Default::default()
            });
        timing.file_count += 1;
        timing.total_bytes += file.size_bytes;
        timing.parse_ms += file.parse_ms;
        timing.resolve_ms += file.resolve_ms;
        timing.total_ms += file.total_ms;
    }
    let mut timings: Vec<_> = by_language.into_values().collect();
    timings.sort_by(|a, b| b.total_ms.total_cmp(&a.total_ms));
    timings
}
