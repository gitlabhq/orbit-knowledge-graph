use std::collections::BTreeMap;
use std::sync::Arc;

use super::Report;
use crate::language::SupportLang;
use crate::{Envelope, Error};
use arrow::record_batch::RecordBatch;
use rule_engine::sentinel::Sentinel;
use rule_engine::{Config, Engine};
use rustc_hash::FxHashSet;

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
    let order = Arc::new(Order::default());
    let cancelled = options.cancelled.clone();
    let failure = order.clone();
    let run = Sentinel::new("run", "", limits.budget("total_ms"))
        .with_cancellation(Arc::new(move || failure.failed() || cancelled()));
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
                |engine, session| {
                    super::unparsed(
                        engine,
                        &repository,
                        session,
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
                    let mut turn = TurnGuard { order, ok: false };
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

/// Whose turn it is to emit: families emit in order, and a failure ends
/// every turn.
#[derive(Default)]
struct Order {
    turn: std::sync::Mutex<Turn>,
    advanced: std::sync::Condvar,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    Next(usize),
    Failed,
}

impl Default for Turn {
    fn default() -> Self {
        Turn::Next(0)
    }
}

impl Order {
    fn lock(&self) -> std::sync::MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn failed(&self) -> bool {
        *self.lock() == Turn::Failed
    }

    /// Waits until it is family `index`'s turn or a family failed.
    fn wait(&self, index: usize) {
        drop(
            self.advanced
                .wait_while(
                    self.lock(),
                    |turn| matches!(turn, Turn::Next(n) if *n < index),
                )
                .unwrap_or_else(|e| e.into_inner()),
        );
    }
}

/// A family's turn: dropped, it passes the turn on if the family succeeded
/// and ends every turn otherwise.
struct TurnGuard<'a> {
    order: &'a Order,
    ok: bool,
}

impl Drop for TurnGuard<'_> {
    fn drop(&mut self) {
        let mut turn = self.order.lock();
        *turn = match (*turn, self.ok) {
            (Turn::Next(n), true) => Turn::Next(n + 1),
            _ => Turn::Failed,
        };
        drop(turn);
        self.order.advanced.notify_all();
    }
}

fn on_worker_pool<T: Send>(
    family: &'static str,
    threads: usize,
    work: impl FnOnce() -> Result<T, Error> + Send,
) -> Result<T, Error> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .stack_size(WORKER_STACK_BYTES)
            .build()
            .map_err(|error| rule_engine::Error(error.to_string()))?
            .install(work)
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
