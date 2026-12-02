use std::collections::BTreeMap;
use std::sync::Arc;

use super::Report;
use crate::language::SupportLang;
use crate::{Envelope, Error};
use arrow::record_batch::RecordBatch;
use rustc_hash::FxHashSet;
use tree_vm::Limits;
use tree_vm::{Config, Engine, Meter};

pub const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

pub type PhaseHook = Arc<dyn Fn(&str, &str, usize) + Send + Sync>;

pub struct Options {
    pub limits: Config,
    pub worker_threads: usize,
    pub concurrent_families: usize,
    pub small_family_files: usize,
    pub batch_bytes: usize,
    pub cancelled: Arc<dyn Fn() -> bool + Send + Sync>,
    pub family_finished: Arc<dyn Fn() + Send + Sync>,
    pub phase_started: PhaseHook,
}

pub fn repository<E: std::fmt::Display>(
    repository: Arc<orbit_utils::vfs::Vfs<()>>,
    options: Options,
    envelope: &Envelope<'_>,
    ontology: &ontology::Ontology,
    export_config: &crate::backend::tables::ExportConfig,
    emit: impl Fn(Vec<(String, RecordBatch)>) -> Result<(), E> + Sync,
) -> Result<Report, Error> {
    let limits = options.limits;
    let order = Arc::new(tree_vm::Scheduler::pool());
    let cancelled = options.cancelled.clone();
    let failure = order.clone();
    let run = Limits::of(&limits).cancel(Arc::new(move || failure.failed() || cancelled()));
    run.check()?;
    let emit = |batches| -> Result<(), Error> {
        run.check()?;
        emit(batches).map_err(|error| {
            Error::Export(arrow::error::ArrowError::ExternalError(
                error.to_string().into(),
            ))
        })?;
        run.check()?;
        Ok(())
    };
    let selected: FxHashSet<_> = super::candidates(&repository, limits.max_inputs)
        .map(|file| file.path.to_string())
        .collect();
    let mut families = BTreeMap::new();
    for path in &selected {
        if let Some(language) = SupportLang::from_path(path) {
            *families.entry(language.group()).or_insert(0usize) += 1;
        }
    }
    let mut result = Report::default();
    if families.is_empty() {
        on_worker_pool("none", 1, || {
            (options.phase_started)("none", "export", repository.usage().files);
            let tables = |engine: &Engine| {
                let mut tables =
                    crate::backend::tables::Tables::load(engine, ontology, export_config)?;
                tables.batch_bytes = options.batch_bytes;
                Ok(tables)
            };
            let scope = crate::backend::tables::Scope::all();
            emit(crate::backend::tables::export_unparsed(
                tables,
                envelope,
                &scope,
                |engine, step| {
                    super::unparsed(
                        engine,
                        &repository,
                        step,
                        &std::collections::HashSet::new(),
                        &super::Outcomes::listed(&repository),
                    )
                },
            )?)
        })?;
        return Ok(result);
    }
    let first = *families.first_key_value().expect("nonempty families").0;
    let owns = |family: &str, path: &str| {
        SupportLang::from_path(path)
            .filter(|_| selected.contains(path))
            .map_or(first, SupportLang::group)
            == family
    };
    let worker_threads = match options.worker_threads {
        0 => std::thread::available_parallelism().map_or(1, usize::from),
        n => n,
    };
    std::thread::scope(|scope| -> Result<(), Error> {
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut pending = families
            .into_iter()
            .enumerate()
            .map(|(index, family)| (index, family, sender.clone()))
            .collect::<Vec<_>>()
            .into_iter();
        drop(sender);
        let mut running = 0;
        loop {
            let idle = options.concurrent_families.max(1) - running;
            for (index, (family, file_count), sender) in pending.by_ref().take(idle) {
                running += 1;
                let (run, repository, owns, emit, limits, order) =
                    (&run, &repository, &owns, &emit, &limits, &*order);
                let phase_started = options.phase_started.clone();
                let family_threads = if file_count <= options.small_family_files {
                    (worker_threads / 4).max(2).min(worker_threads)
                } else {
                    worker_threads
                };
                scope.spawn(move || {
                    let mut turn = order.turn();
                    let outcome = run.check().map_err(Error::from).and_then(|()| {
                        on_worker_pool(family, family_threads, || {
                            let (report, batches) = {
                                let engine = crate::CodeGraph::engine(family)
                                    .config(limits.clone())
                                    .build()?;
                                phase_started(family, "index", file_count);
                                let (graph, mut report) = super::index(&engine, repository, run)?;
                                report.unread_files.retain(|path| owns(family, path));
                                run.check()?;
                                let mut tables = crate::backend::tables::Tables::load(
                                    &engine,
                                    ontology,
                                    export_config,
                                )?;
                                tables.batch_bytes = options.batch_bytes;
                                phase_started(family, "export", file_count);
                                let scope = crate::backend::tables::Scope {
                                    include_directories: family == first,
                                    owns_file: &|path| owns(family, path),
                                    only: None,
                                };
                                let batches = crate::backend::tables::export(
                                    &engine, &graph, &report, &tables, envelope, &scope,
                                )?;
                                (report, batches)
                            };
                            order.wait(index);
                            run.check()?;
                            emit(batches)?;
                            Ok(report)
                        })
                    });
                    turn.ok = outcome.is_ok();
                    drop(turn);
                    let _ = sender.send(outcome);
                });
            }
            let Ok(outcome) = receiver.recv() else {
                break;
            };
            running -= 1;
            let report = match outcome {
                Ok(report) => report,
                Err(error) => return Err(error),
            };
            result.skipped.extend(report.skipped);
            result.limited.extend(report.limited);
            result.unread_files.extend(report.unread_files);
            result.files.extend(report.files);
            (options.family_finished)();
        }
        Ok(())
    })?;
    Ok(result)
}

fn on_worker_pool<T: Send>(
    family: &'static str,
    threads: usize,
    work: impl FnOnce() -> Result<T, Error> + Send,
) -> Result<T, Error> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        tree_vm::Scheduler::threads(threads, WORKER_STACK_BYTES)?.install(work)
    }))
    .unwrap_or_else(|payload| {
        Err(Error::Panic {
            family,
            message: payload
                .downcast_ref::<&str>()
                .map(|message| message.to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_default(),
        })
    })
}
