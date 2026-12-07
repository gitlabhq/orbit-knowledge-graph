use std::{collections::BTreeMap, fs::File as OutputFile, path::PathBuf, sync::Arc, time::Instant};

use arrow::{ipc::writer::FileWriter, record_batch::RecordBatch};
use code_graph_incremental::{Envelope, Scalar, backend::tables::ExportConfig, driver};
use orbit_utils::{
    vfs::{Vfs, sources::Directory},
    vfs_policies::CodePolicy,
};
use tree_vm::Config;

#[cfg(feature = "profile")]
#[global_allocator]
static HEAP: heap_count::Counting = heap_count::Counting;

#[cfg(feature = "profile")]
const STEPS: [&str; 8] = ["open", "call", "apply", "close", "drop", "", "", "other"];

#[cfg(feature = "profile")]
struct Tagged(Arc<dyn tree_vm::Observer>);

#[cfg(feature = "profile")]
impl tree_vm::Observer for Tagged {
    fn on(&self, group: &str, e: tree_vm::Event<'_>) {
        if let tree_vm::Event::Started { node, step } = e {
            let step = STEPS.iter().position(|s| *s == step).unwrap_or(7);
            heap_count::set_tag(1 + node as u16 * 8 + step as u16);
        }
        self.0.on(group, e);
    }
}

#[cfg(feature = "profile")]
fn sample_heap(dir: PathBuf, started: Instant) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut out = std::io::BufWriter::new(OutputFile::create(dir.join("heap.tsv"))?);
    writeln!(out, "ts_ms\tnode\tstep\tclass\tbytes\tcount")?;
    loop {
        std::thread::sleep(std::time::Duration::from_secs(1));
        let ts = started.elapsed().as_millis();
        for (tag, class, bytes, count) in heap_count::live() {
            let (node, step) = match tag {
                0 => (-1, "none"),
                t => ((t as i64 - 1) / 8, STEPS[(t as usize - 1) % 8]),
            };
            writeln!(out, "{ts}\t{node}\t{step}\t{class}\t{bytes}\t{count}")?;
        }
        out.flush()?;
        for trace in heap_count::take_big() {
            eprintln!("BIG {trace}");
        }
    }
}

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
            let dir = PathBuf::from(dir);
            let observer = driver::observe(&dir)?;
            if let Some(bytes) = std::env::var("CGI_HEAP_TRACE_BYTES")
                .ok()
                .and_then(|b| b.parse().ok())
            {
                heap_count::trace_from(bytes);
            }
            std::thread::spawn(move || sample_heap(dir, started));
            Arc::new(Tagged(observer))
        }
        None => Arc::new(()),
    };
    #[cfg(not(feature = "profile"))]
    let observer: Arc<dyn tree_vm::Observer> = Arc::new(());
    let options = driver::Options {
        limits: Config::UNLIMITED,
        threads: setting("CGI_WORKER_THREADS", 0),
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
    let routing = code_graph_incremental::language::routing(&[]);
    let selected_files =
        driver::candidates(&repository, &routing, options.limits.max_inputs).count();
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
    let mut unread: Vec<&str> = (report.failures.iter())
        .filter(|f| f.reason == "fault_file_read")
        .map(|f| f.name.as_str())
        .collect();
    unread.sort_unstable();
    unread.dedup();
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "repository": root, "output": output, "elapsed_seconds": started.elapsed().as_secs_f64(),
            "selected_files": selected_files, "rows": counts,
            "skipped": report.failures.iter().filter_map(|f| f.stop.as_ref()).map(ToString::to_string).collect::<Vec<_>>(),
            "unread_files": unread,
        }))?
    );
    Ok(())
}
