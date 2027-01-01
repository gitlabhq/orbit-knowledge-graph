use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use code_graph::v2::error::{AbortPhase, CodeGraphError, FaultedFile, FileFault, FileSkip};
use code_graph::v2::pipeline::{LanguageTimings, PhaseTimings, PipelineStats};
use code_graph::v2::{OnBatch, SinkError};
use code_graph_incremental::backend::tables::{self, ExportConfig, Scope, Tables};
use code_graph_incremental::frontend::{SyncLimits, content_print, sync_vfs};
use code_graph_incremental::language::Language;
use code_graph_incremental::{Envelope, Error, Scalar};
use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm_next::vm::run_pipeline;
use tree_vm_next::{Config, Event, Signals, Sym};

use super::super::pipeline::IndexingReport;
use super::super::{
    arrow_converter::{IndexerEnvelope, route_graph},
    config::CodeTableNames,
};
use super::{Options, Repository, output::Output};

pub(in crate::modules::code) fn run(
    repository: Repository,
    options: Options,
    envelope: IndexerEnvelope,
    ontology: Arc<ontology::Ontology>,
    tables: Arc<CodeTableNames>,
    on_batch: Arc<OnBatch>,
) -> Result<IndexingReport, SinkError> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        run_inner(repository, options, envelope, ontology, tables, on_batch)
    })) {
        Ok(result) => result,
        Err(payload) => {
            let msg = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("unknown panic");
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
                        context: "panic".into(),
                        message: format!("incremental indexing panicked: {msg}"),
                    }
                    .into(),
                ],
                skipped: Vec::new(),
                limited: Vec::new(),
                faults: Vec::new(),
            })
        }
    }
}

fn run_inner(
    repository: Repository,
    options: Options,
    envelope: IndexerEnvelope,
    ontology: Arc<ontology::Ontology>,
    tables: Arc<CodeTableNames>,
    on_batch: Arc<OnBatch>,
) -> Result<IndexingReport, SinkError> {
    let started = std::time::Instant::now();
    let dropped = repository.usage().dropped_listed;
    if dropped > 0 {
        orbit_log_fields::warn!(
            safe(SKIPPED_COUNT) = dropped,
            safe(REASON) = "file_limit",
            "listed-only files past the repository file limit have no File row"
        );
    }
    let mut stats = PipelineStats {
        files_discovered: repository.usage().files + dropped,
        bytes_discovered: repository.usage().bytes,
        files_parsed: repository
            .files()
            .filter(|file| matches!(file.decision(), orbit_utils::vfs::Decision::Keep(())))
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

    let compiled = match code_graph_incremental::plan() {
        Ok(plan) => plan,
        Err(error) => {
            return Ok(IndexingReport {
                stats,
                errors: vec![
                    CodeGraphError::Internal {
                        context: "load".into(),
                        message: error.to_string(),
                    }
                    .into(),
                ],
                skipped: Vec::new(),
                limited: Vec::new(),
                faults: Vec::new(),
            });
        }
    };
    let mut export_tables = match Tables::load(&ontology, &export_config) {
        Ok(loaded) => loaded,
        Err(error) => {
            return Ok(IndexingReport {
                stats,
                errors: vec![
                    CodeGraphError::Internal {
                        context: "load".into(),
                        message: error.to_string(),
                    }
                    .into(),
                ],
                skipped: Vec::new(),
                limited: Vec::new(),
                faults: Vec::new(),
            });
        }
    };
    export_tables.batch_bytes = options.batch_bytes;

    let abort = Arc::new(AtomicBool::new(false));
    let mut session = compiled.new_session(Config {
        budget_ms: 0,
        budgets: options
            .limits
            .budgets
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect(),
        max_edges: options.limits.max_tree_edges,
        max_steps: 0,
        abort: Some(Arc::clone(&abort)),
    });
    let _threads = options.threads;
    let sync_limits = SyncLimits {
        max_inputs: options.limits.max_inputs,
        max_tree_depth: options.limits.max_tree_depth,
        max_manifest_bytes: options.limits.max_set_input_bytes,
        file_parse_ms: options.limits.file_parse_ms(),
    };
    let sync_result = sync_vfs(
        &mut session,
        compiled,
        &[],
        &repository,
        None,
        sync_limits,
        &content_print,
        &|| {
            let stop = cancelled();
            if stop {
                abort.store(true, Ordering::Relaxed);
            }
            stop
        },
    );
    let report = match sync_result {
        Ok(report) => report,
        Err(Error::Killed(msg)) if !cancelled() => return Err(SinkError(msg)),
        Err(error) => {
            let errors = if cancelled() {
                Vec::new()
            } else {
                vec![
                    CodeGraphError::Internal {
                        context: "sync".into(),
                        message: error.to_string(),
                    }
                    .into(),
                ]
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

    stats.files_parsed = report.parsed_candidates;
    let files_set = compiled
        .sets
        .get("per_input")
        .copied()
        .unwrap_or_else(|| Sym::from_str("files"));
    let file_count = session
        .items
        .iter()
        .filter(|e| e.alive && e.set == files_set)
        .count();
    if cancelled() {
        return Ok(IndexingReport {
            stats,
            errors: Vec::new(),
            skipped: Vec::new(),
            limited: Vec::new(),
            faults: Vec::new(),
        });
    }
    (options.phase_started)("all", "index", file_count);
    let (signals, rx) = Signals::channel();
    struct StopWatcher<'a> {
        done: &'a AtomicBool,
        thread: std::thread::Thread,
    }
    impl Drop for StopWatcher<'_> {
        fn drop(&mut self) {
            self.done.store(true, Ordering::Release);
            self.thread.unpark();
        }
    }
    let pipeline_done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            while !pipeline_done.load(Ordering::Acquire) {
                if cancelled() {
                    abort.store(true, Ordering::Relaxed);
                    break;
                }
                std::thread::park_timeout(std::time::Duration::from_millis(50));
            }
        });
        let _stop = StopWatcher {
            done: &pipeline_done,
            thread: watcher.thread().clone(),
        };
        run_pipeline(&compiled.plan, &mut session, &signals);
    });
    drop(signals);
    let mut skipped_cuts = Vec::new();
    let mut cut_files = FxHashSet::default();
    let mut seen_cuts = FxHashSet::default();
    for event in rx {
        if let Event::Item {
            phase,
            item,
            reason,
            ns,
        } = event
            && reason != "slow"
        {
            let ms = ns / 1_000_000;
            let label = match (reason, phase.as_str()) {
                ("timeout", "canonicalize" | "normalize" | "dissolve") => "rewrite",
                ("timeout", "inherit" | "link") => "link",
                ("timeout", "stars" | "imports" | "supertypes" | "resolve") => "resolve",
                _ => reason,
            };
            if seen_cuts.insert((label.to_owned(), item.clone())) {
                if !item.is_empty() {
                    cut_files.insert(item.clone());
                }
                skipped_cuts.push(skipped_file(
                    label,
                    item,
                    format!("{phase}: {reason} ({ms}ms)"),
                ));
            }
        }
    }
    (options.phase_started)("all", "export", file_count);
    (options.family_finished)();

    if cancelled() {
        return Ok(IndexingReport {
            stats,
            errors: Vec::new(),
            skipped: Vec::new(),
            limited: Vec::new(),
            faults: Vec::new(),
        });
    }

    let export_env = Envelope::new([
        ("project_id", Scalar::Int(envelope.project_id)),
        ("branch", Scalar::Str(&envelope.branch)),
        ("commit_sha", Scalar::Str(&envelope.commit_sha)),
        (
            "traversal_path",
            Scalar::Str(envelope.traversal_path.as_str()),
        ),
        ("_version", Scalar::Int(envelope.version_micros)),
        ("_deleted", Scalar::Bool(false)),
    ]);
    let batches = match tables::export(&session, &export_tables, &export_env, &Scope::all()) {
        Ok(batches) => batches,
        Err(error) => {
            return Ok(IndexingReport {
                stats,
                errors: vec![
                    CodeGraphError::ArrowConversion {
                        message: error.to_string(),
                    }
                    .into(),
                ],
                skipped: Vec::new(),
                limited: Vec::new(),
                faults: Vec::new(),
            });
        }
    };
    for converted in output.convert(batches)? {
        stats.files_indexed += converted.files.num_rows();
        stats.directories_indexed += converted.directories.num_rows();
        stats.definitions_count += converted.definitions.num_rows();
        stats.imports_count += converted.imported_symbols.num_rows();
        stats.edges_count += converted.edges.num_rows();
        for (table, batch) in route_graph(converted, &tables)? {
            if cancelled() {
                return Err(SinkError("indexing cancelled".into()));
            }
            on_batch(&table, batch)?;
        }
    }

    stats.phase_timings.total_ms = started.elapsed().as_secs_f64() * 1000.0;
    stats.phase_timings.language_processing_ms = stats.phase_timings.total_ms;
    let indexed_names: Vec<String> = session
        .items
        .iter()
        .filter(|e| e.alive && e.set == files_set && !cut_files.contains(e.name.as_str()))
        .map(|e| e.name.clone())
        .collect();
    stats.language_timings = language_timings(indexed_names.iter(), &sizes);
    let mut skipped: Vec<_> = report
        .failures
        .iter()
        .filter(|f| f.cut && !matches!(f.reason.as_str(), "unread" | "fault_file_read"))
        .map(|f| skipped_file(&f.reason, f.name.clone(), f.reason.clone()))
        .collect();
    skipped.extend(skipped_cuts);
    let limited: Vec<_> = report
        .limited
        .into_iter()
        .map(|f| skipped_file(&f.reason, f.name, f.reason.clone()))
        .collect();
    let faults = report
        .failures
        .into_iter()
        .filter(|f| matches!(f.reason.as_str(), "unread" | "fault_file_read"))
        .map(|f| FaultedFile {
            path: f.name,
            kind: FileFault::FileRead,
            detail: "source or manifest could not be read".into(),
        })
        .collect();
    Ok(IndexingReport {
        stats,
        errors: Vec::new(),
        skipped,
        limited,
        faults,
    })
}

fn skipped_file(label: &str, path: String, detail: String) -> code_graph::v2::error::SkippedFile {
    let family =
        (matches!(label, "resolve" | "phase_timeout") && path.is_empty()).then(String::new);
    let kind = match label {
        "resolve" | "phase_timeout" if path.is_empty() => FileSkip::CrossFileTimeout,
        "resolve" => FileSkip::ResolveTimeout,
        "names" => FileSkip::TooManyNames,
        "parse" | "skip_timeout_parse" => FileSkip::Timeout(AbortPhase::Parse),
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
        family,
        path,
        kind,
    }
}

fn language_timings<'a>(
    indexed: impl Iterator<Item = &'a String>,
    sizes: &FxHashMap<String, u64>,
) -> Vec<LanguageTimings> {
    let mut by_language: BTreeMap<&str, LanguageTimings> = BTreeMap::new();
    for path in indexed {
        let Some(language) = Language::from_path(path) else {
            continue;
        };
        let timing = by_language
            .entry(language.name())
            .or_insert_with(|| LanguageTimings {
                language: language.name().to_owned(),
                ..Default::default()
            });
        timing.file_count += 1;
        timing.total_bytes += sizes.get(path).copied().unwrap_or_default();
    }
    by_language.into_values().collect()
}
