use std::{collections::BTreeMap, fs::File as OutputFile, path::PathBuf, sync::Arc, time::Instant};

use arrow::{ipc::writer::FileWriter, record_batch::RecordBatch};
use code_graph_incremental::{Envelope, Scalar, backend::tables::ExportConfig, driver};
use orbit_utils::{
    vfs::{Vfs, sources::Directory},
    vfs_policies::CodePolicy,
};
use tree_vm::Config;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let root = PathBuf::from(args.next().ok_or("usage: index REPOSITORY OUTPUT_DIR")?);
    let output = PathBuf::from(args.next().ok_or("missing OUTPUT_DIR")?);
    std::fs::create_dir(&output)?;
    let started = Instant::now();
    let repository = Arc::new(Vfs::load(
        Directory(&root),
        CodePolicy,
        Default::default(),
        Default::default(),
    )?);
    eprintln!(
        "VFS: {} files, {} bytes, {:.2}s",
        repository.usage().files,
        repository.usage().bytes,
        started.elapsed().as_secs_f64()
    );
    let started_family = Arc::new(std::sync::Mutex::new(BTreeMap::<String, Instant>::new()));
    let setting = |name: &str, default: usize| {
        std::env::var(name)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(default)
    };
    #[cfg(feature = "profile")]
    let observer: Arc<dyn tree_vm::Observer> = match std::env::var_os("CGI_OBSERVE_DIR") {
        Some(dir) => {
            let every = setting("CGI_OBSERVE_SAMPLE_MS", 1000) as u64;
            let trace = std::env::var("CGI_TRACE").unwrap_or_default();
            tree_vm::Tsv::new(
                dir.as_ref(),
                std::time::Duration::from_millis(every),
                &trace,
            )?
        }
        None => Arc::new(()),
    };
    #[cfg(not(feature = "profile"))]
    let observer: Arc<dyn tree_vm::Observer> = Arc::new(());
    let options = driver::Options {
        limits: Config::UNLIMITED,
        groups: tree_vm::Groups {
            threads: setting("CGI_WORKER_THREADS", 0),
            concurrent: setting("CGI_CONCURRENT_FAMILIES", 2),
            small_inputs: 0,
            ..tree_vm::Groups::default()
        },
        batch_bytes: orbit_arrow::BATCH_BYTES,
        cancelled: Arc::new(|| false),
        family_finished: Arc::new(move || {
            eprintln!("family finished at {:.1}s", started.elapsed().as_secs_f64())
        }),
        phase_started: Arc::new(move |family, phase, files| {
            let mut times = started_family.lock().unwrap_or_else(|e| e.into_inner());
            let since = times.insert(family.to_string(), Instant::now());
            eprintln!(
                "family {family}: {phase} starts, {files} files, at {:.1}s{}",
                started.elapsed().as_secs_f64(),
                since.map_or(String::new(), |at| format!(
                    ", previous phase took {:.1}s",
                    at.elapsed().as_secs_f64()
                ))
            );
        }),
        observer,
    };
    let selected_files =
        code_graph_incremental::driver::candidates(&repository, options.limits.max_inputs).count();
    let ontology = ontology::Ontology::load_embedded()?;
    let written = std::sync::Mutex::new((BTreeMap::<String, usize>::new(), 0));
    let report = driver::repository(
        repository,
        options,
        &Envelope::new([
            ("project_id", Scalar::Int(1)),
            ("branch", Scalar::Str("local")),
            ("commit_sha", Scalar::Str("working-tree")),
        ]),
        &ontology,
        &ExportConfig::default(),
        |batches: Vec<(String, RecordBatch)>| -> Result<(), Box<dyn std::error::Error>> {
            let mut written = written.lock().map_err(|error| error.to_string())?;
            let (counts, batch_number) = &mut *written;
            for (table, batch) in batches {
                *counts.entry(table.clone()).or_default() += batch.num_rows();
                let path = output.join(format!("{batch_number:04}-{table}.arrow"));
                let mut writer = FileWriter::try_new(OutputFile::create(path)?, &batch.schema())?;
                writer.write(&batch)?;
                writer.finish()?;
                eprintln!("{table}: {} rows", batch.num_rows());
                *batch_number += 1;
            }
            Ok(())
        },
    )?;
    let (counts, _) = written.into_inner().map_err(|error| error.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "repository": root, "output": output, "elapsed_seconds": started.elapsed().as_secs_f64(),
            "selected_files": selected_files, "rows": counts,
            "skipped": report.kills.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "unread_files": report.unread,
        }))?
    );
    Ok(())
}
