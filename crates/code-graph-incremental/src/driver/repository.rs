use std::sync::Arc;

use super::Report;
use crate::{Envelope, Error};
use arrow::record_batch::RecordBatch;
use tree_vm::{Config, Meter};

pub const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

pub type PhaseHook = Arc<dyn Fn(&str, &str, usize) + Send + Sync>;

pub struct Options {
    pub limits: Config,
    /// Worker threads; zero uses every core.
    pub threads: usize,
    pub batch_bytes: usize,
    pub cancelled: Arc<dyn Fn() -> bool + Send + Sync>,
    pub family_finished: Arc<dyn Fn() + Send + Sync>,
    pub phase_started: PhaseHook,
    pub observer: Arc<dyn tree_vm::Observer>,
}

pub fn repository<E: std::fmt::Display>(
    repository: Arc<orbit_utils::vfs::Vfs<()>>,
    options: Options,
    envelope: &Envelope<'_>,
    ontology: &ontology::Ontology,
    export_config: &crate::backend::tables::ExportConfig,
    emit: impl Fn(Vec<(String, RecordBatch)>) -> Result<(), E> + Sync,
) -> Result<Report, Error> {
    let run = Meter::none().cancel(options.cancelled.clone());
    run.spend()?;
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(options.threads)
        .stack_size(WORKER_STACK_BYTES)
        .build()
        .map_err(|e| Error::Load(tree_vm::Error::new("thread_pool", e.to_string())))?;
    let work = || -> Result<Report, Error> {
        let engine = crate::engine(&[])
            .config(tree_vm::Config {
                threads: options.threads,
                stack_bytes: WORKER_STACK_BYTES,
                ..options.limits.clone()
            })
            .observer(options.observer.clone())
            .build()?;
        let files = repository.usage().files;
        (options.phase_started)("all", "index", files);
        // No session outlives this run, so no print is ever compared.
        let unkept = |_: &orbit_utils::vfs::Vfs<()>, _: &str| tree_vm::Fingerprint::default();
        let (session, mut report) = super::index(
            &engine,
            tree_vm::Session::default(),
            &repository,
            &unkept,
            &run,
        )?;
        run.spend()?;
        let mut tables = crate::backend::tables::Tables::load(ontology, export_config)?;
        tables.batch_bytes = options.batch_bytes;
        (options.phase_started)("all", "export", files);
        let scope = crate::backend::tables::Scope::all();
        let batches =
            crate::backend::tables::export(&engine, &session, &report, &tables, envelope, &scope)?;
        drop(session);
        report.output = tree_vm::Output::default();
        emit(batches).map_err(|error| {
            Error::Export(arrow::error::ArrowError::ExternalError(
                error.to_string().into(),
            ))
        })?;
        (options.family_finished)();
        Ok(report)
    };
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pool.install(work))).unwrap_or_else(
        |payload| {
            Err(Error::Panic {
                family: "all".into(),
                message: (payload.downcast_ref::<&str>().map(|m| m.to_string()))
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_default(),
            })
        },
    )
}
