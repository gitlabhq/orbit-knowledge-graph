//! The TSV streams the profiler writes to `CGI_OBSERVE_DIR`, one file per
//! stream with a header row. Rows are buffered and flushed when a tree ends,
//! so a run killed at any point leaves whole rows. A thread samples memory
//! every `CGI_OBSERVE_SAMPLE_MS` (default 1000) into `memory.tsv`.

use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub(crate) enum Stream {
    Transitions,
    Counters,
    Calls,
    Stacks,
    Selects,
    Kills,
    Memory,
    Checkpoints,
}

const STREAMS: [(&str, &str); 8] = [
    (
        "transitions",
        "ts_ms\tgroup\tphase\tround\ttree\tevent\tfrom\tto",
    ),
    (
        "counters",
        "tree\tphase\tdefinition\tcalls\thits\tmisses\tcycles\tstored\tnever_reused\tbytes\tself_ms\tdist_64\tdist_1k\tdist_16k\tdist_more",
    ),
    (
        "calls",
        "tree\tphase\tcaller\tcallee\tcalls\tincl_ms\tself_ms\tcycle_hits",
    ),
    ("stacks", "tree\tstack\tself_ms"),
    ("selects", "tree\tpattern\tcalls\tscanned\tmatched"),
    ("kills", "tree\tphase\tcause\tspent\tbudget"),
    (
        "memory",
        "ts_ms\trss_bytes\tfootprint_bytes\tmemo_entries\tmemo_bytes",
    ),
    ("checkpoints", "group\tmachine\tphase\tat\tdirty\tedges"),
];

pub(crate) struct Sink {
    start: Instant,
    files: Mutex<Vec<BufWriter<File>>>,
    /// Memo entries and their bytes stored by the runs still open.
    pub(crate) memo_entries: AtomicI64,
    pub(crate) memo_bytes: AtomicI64,
}

pub(crate) static SINK: LazyLock<Option<Sink>> = LazyLock::new(|| {
    let dir = PathBuf::from(std::env::var_os("CGI_OBSERVE_DIR")?);
    std::fs::create_dir_all(&dir).expect("create CGI_OBSERVE_DIR");
    let files = STREAMS
        .iter()
        .map(|(name, header)| {
            let file = File::create(dir.join(format!("{name}.tsv"))).expect("create a stream");
            let mut w = BufWriter::with_capacity(1 << 16, file);
            writeln!(w, "{header}").expect("write a stream header");
            w
        })
        .collect();
    let every = std::env::var("CGI_OBSERVE_SAMPLE_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(1000);
    std::thread::spawn(move || sample(Duration::from_millis(every)));
    Some(Sink {
        start: Instant::now(),
        files: Mutex::new(files),
        memo_entries: AtomicI64::new(0),
        memo_bytes: AtomicI64::new(0),
    })
});

impl Sink {
    pub(crate) fn ms(&self) -> f64 {
        self.start.elapsed().as_secs_f64() * 1e3
    }

    /// Appends each stream's rows, then flushes every stream if `flush`.
    pub(crate) fn write(&self, rows: &[(Stream, &str)], flush: bool) {
        let mut files = self.files.lock().unwrap_or_else(|e| e.into_inner());
        for &(stream, text) in rows {
            files[stream as usize]
                .write_all(text.as_bytes())
                .expect("write a stream");
        }
        if flush {
            for w in files.iter_mut() {
                w.flush().expect("flush a stream");
            }
        }
    }
}

/// Flushes every stream; a no-op without `CGI_OBSERVE_DIR`.
pub fn flush() {
    if let Some(sink) = &*SINK {
        sink.write(&[], true);
    }
}

fn sample(every: Duration) {
    loop {
        std::thread::sleep(every);
        let Some(sink) = &*SINK else { return };
        let (rss, footprint) = usage();
        let row = format!(
            "{:.3}\t{rss}\t{footprint}\t{}\t{}\n",
            sink.ms(),
            sink.memo_entries.load(Ordering::Relaxed),
            sink.memo_bytes.load(Ordering::Relaxed)
        );
        sink.write(&[(Stream::Memory, &row)], true);
    }
}

/// Resident and physical-footprint bytes of this process.
#[cfg(target_os = "macos")]
fn usage() -> (u64, u64) {
    use libproc::pid_rusage::{RUsageInfoV2, pidrusage};
    pidrusage::<RUsageInfoV2>(std::process::id() as i32)
        .map_or((0, 0), |u| (u.ri_resident_size, u.ri_phys_footprint))
}

/// Resident bytes of this process, twice: Linux has no footprint.
#[cfg(not(target_os = "macos"))]
fn usage() -> (u64, u64) {
    let rss = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            let line = s.lines().find(|l| l.starts_with("VmRSS:"))?;
            line.split_whitespace().nth(1)?.parse::<u64>().ok()
        })
        .map_or(0, |kib| kib * 1024);
    (rss, rss)
}
