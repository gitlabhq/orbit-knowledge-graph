use std::collections::BTreeMap;
use std::sync::Arc;

use super::Report;
use crate::language::Language;
use crate::{Envelope, Error};
use arrow::record_batch::RecordBatch;
use rustc_hash::FxHashSet;
use tree_vm::Meter;
use tree_vm::{Config, Engine};

pub const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

pub type PhaseHook = Arc<dyn Fn(&str, &str, usize) + Send + Sync>;

pub struct Options {
    pub limits: Config,
    pub groups: tree_vm::Groups,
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
    let limits = options.limits;
    let run = Meter::none().cancel(options.cancelled.clone());
    run.spend()?;
    let emit = |batches| -> Result<(), Error> {
        emit(batches).map_err(|error| {
            Error::Export(arrow::error::ArrowError::ExternalError(
                error.to_string().into(),
            ))
        })
    };
    let selected: FxHashSet<_> = super::candidates(&repository, limits.max_inputs)
        .map(|file| file.path.to_string())
        .collect();
    let mut families = BTreeMap::new();
    for path in &selected {
        if let Some(language) = Language::from_path(path) {
            *families.entry(language.group()).or_insert(0usize) += 1;
        }
    }
    // No session outlives this run, so no print is ever compared.
    let unkept = |_: &orbit_utils::vfs::Vfs<()>, _: &str| tree_vm::Fingerprint::default();
    let mut result = Report::default();
    if families.is_empty() {
        let single = tree_vm::Groups {
            threads: 1,
            ..options.groups
        };
        tree_vm::Scheduler::groups(
            &single,
            &[("none", 0)],
            &run,
            |_, _| {
                (options.phase_started)("none", "export", repository.usage().files);
                let tables = |engine: &Engine| {
                    let mut tables =
                        crate::backend::tables::Tables::load(engine, ontology, export_config)?;
                    tables.batch_bytes = options.batch_bytes;
                    Ok(tables)
                };
                let scope = crate::backend::tables::Scope::all();
                crate::backend::tables::export_unparsed(tables, envelope, &scope, |engine| {
                    super::index(
                        engine,
                        "",
                        tree_vm::Session::default(),
                        &repository,
                        &unkept,
                        &Meter::none(),
                    )
                })
            },
            |_, batches| emit(batches),
        )?;
        return Ok(result);
    }
    let first = *families.first_key_value().expect("nonempty families").0;
    let owns = |family: &str, path: &str| {
        Language::from_path(path)
            .filter(|_| selected.contains(path))
            .map_or(first, Language::group)
            == family
    };
    let groups: Vec<(&str, usize)> = families.into_iter().collect();
    let reports = tree_vm::Scheduler::groups(
        &options.groups,
        &groups,
        &run,
        |index, run| {
            let (family, file_count) = groups[index];
            let engine = crate::CodeGraph::engine(family)
                .config(limits.clone())
                .observer(options.observer.clone())
                .build()?;
            (options.phase_started)(family, "index", file_count);
            let (graph, mut report) = super::index(
                &engine,
                family,
                tree_vm::Session::default(),
                &repository,
                &unkept,
                run,
            )?;
            report
                .failures
                .retain(|failure| owns(family, &failure.name));
            run.spend()?;
            let mut tables =
                crate::backend::tables::Tables::load(&engine, ontology, export_config)?;
            tables.batch_bytes = options.batch_bytes;
            (options.phase_started)(family, "export", file_count);
            let scope = crate::backend::tables::Scope {
                include_directories: family == first,
                owns_file: &|path| owns(family, path),
                only: None,
            };
            let batches = crate::backend::tables::export(
                &engine, &graph, &report, &tables, envelope, &scope,
            )?;
            Ok::<_, Error>((report, batches))
        },
        |_, (mut report, batches): (Report, _)| {
            emit(batches)?;
            (options.family_finished)();
            report.rows = Vec::new();
            Ok(report)
        },
    )?;
    for report in reports {
        result.failures.extend(report.failures);
    }
    Ok(result)
}
