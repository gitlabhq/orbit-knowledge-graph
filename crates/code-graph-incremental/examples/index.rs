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
fn sample_heap(dir: PathBuf, started: Instant) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut out = std::io::BufWriter::new(OutputFile::create(dir.join("heap.tsv"))?);
    writeln!(out, "ts_ms\ttag\tclass\tbytes\tcount")?;
    loop {
        std::thread::sleep(std::time::Duration::from_secs(1));
        let ts = started.elapsed().as_millis();
        for (tag, class, bytes, count) in heap_count::live() {
            writeln!(out, "{ts}\t{tag}\t{class}\t{bytes}\t{count}")?;
        }
        out.flush()?;
        for trace in heap_count::take_big() {
            eprintln!("BIG {trace}");
        }
    }
}

/// Writes `stages.tsv`: wall, allocations and bytes allocated per stage and engine phase, and live bytes at its end.
struct Stages {
    tsv: Option<Arc<driver::Tsv>>,
    out: std::sync::Mutex<(Option<std::io::BufWriter<OutputFile>>, Instant, [i64; 3])>,
}

impl Stages {
    fn new(dir: Option<PathBuf>) -> std::io::Result<Arc<Self>> {
        let file = dir
            .as_ref()
            .map(|d| OutputFile::create(d.join("stages.tsv")))
            .transpose()?;
        let mut file = file.map(std::io::BufWriter::new);
        if let Some(f) = &mut file {
            use std::io::Write as _;
            writeln!(f, "stage\tns\tallocs\tbytes\tlive_bytes")?;
        }
        let tsv = dir.map(|d| driver::Tsv::new(&d)).transpose()?;
        Ok(Arc::new(Stages {
            tsv,
            out: std::sync::Mutex::new((file, Instant::now(), heap())),
        }))
    }

    fn mark(&self, stage: &str, ns: Option<u64>) {
        use std::io::Write as _;
        let mut out = self.out.lock().unwrap_or_else(|e| e.into_inner());
        let (file, at, last) = &mut *out;
        let now = heap();
        let ns = ns.unwrap_or(at.elapsed().as_nanos() as u64);
        if let Some(f) = file {
            let _ = writeln!(
                f,
                "{stage}\t{ns}\t{}\t{}\t{}",
                now[0] - last[0],
                now[1] - last[1],
                now[2]
            );
            let _ = f.flush();
        }
        (*at, *last) = (Instant::now(), now);
    }
}

impl tree_vm::Observer for Stages {
    fn on(&self, e: tree_vm::Event<'_>) {
        if let tree_vm::Event::Phase { phase, ns, .. } = &e {
            self.mark(phase, Some(*ns));
        }
        let Some(t) = &self.tsv else { return };
        if let tree_vm::Event::Span([phase, "evicted"], ..) = e {
            for (label, n) in [("rss", rss()), ("heap", heap()[2] as u64)] {
                t.on(tree_vm::Event::Span([phase, label], 0, n));
            }
        }
        t.on(e);
    }
}

fn rss() -> u64 {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output();
    out.ok()
        .and_then(|o| String::from_utf8(o.stdout).ok()?.trim().parse::<u64>().ok())
        .map_or(0, |kb| kb << 10)
}

#[cfg(feature = "profile")]
fn heap() -> [i64; 3] {
    let t = heap_count::totals();
    [1, 2, 0].map(|i| t.iter().map(|x| x[i]).sum())
}

#[cfg(not(feature = "profile"))]
fn heap() -> [i64; 3] {
    [0; 3]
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
    let observer = match std::env::var_os("CGI_OBSERVE_DIR") {
        Some(dir) => {
            let dir = PathBuf::from(dir);
            #[cfg(feature = "profile")]
            {
                if let Some(bytes) = std::env::var("CGI_HEAP_TRACE_BYTES")
                    .ok()
                    .and_then(|b| b.parse().ok())
                {
                    heap_count::trace_from(bytes);
                }
                let dir = dir.clone();
                std::thread::spawn(move || sample_heap(dir, started));
            }
            Some(dir)
        }
        None => None,
    };
    let stages = Stages::new(observer.clone())?;
    let observer = observer.map(|_| stages.clone());
    let marks = stages.clone();
    let options = driver::Options {
        limits: Config {
            cache_bytes: setting("CGI_CACHE_BYTES", 320 << 20) as u64,
            ..Config::UNLIMITED
        },
        threads: setting("CGI_WORKER_THREADS", 0),
        batch_bytes: orbit_arrow::BATCH_BYTES,
        cancelled: Arc::new(|| false),
        family_finished: Arc::new(move || {
            eprintln!("family finished at {:.1}s", started.elapsed().as_secs_f64())
        }),
        phase_started: Arc::new(move |family, phase, files| {
            marks.mark(
                if phase == "export" {
                    "walk_tail"
                } else {
                    "setup"
                },
                None,
            );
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
        observer: observer.clone().map(|o| o as Arc<dyn tree_vm::Observer>),
    };
    let routing = code_graph_incremental::language::routing(&[]);
    let selected_files =
        driver::candidates(&repository, &routing, options.limits.max_inputs).count();
    let ontology = ontology::Ontology::load_embedded()?;
    let written = std::sync::Mutex::new((BTreeMap::<String, usize>::new(), 0));
    driver::repository(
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
            stages.mark("tables", None);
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
    stages.mark("write", None);
    if let Some(t) = &stages.tsv {
        t.flush()?;
    }
    let (counts, _) = written.into_inner().map_err(|error| error.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "repository": root, "output": output, "elapsed_seconds": started.elapsed().as_secs_f64(),
            "selected_files": selected_files, "rows": counts,
        }))?
    );
    Ok(())
}
