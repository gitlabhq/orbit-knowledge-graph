use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Stream {
    Transitions,
    Counters,
    Calls,
    Stacks,
    Selects,
    Kills,
    Memory,
    Checkpoints,
    Vm,
    Trace,
}

pub(crate) const STREAMS: [(&str, &str, usize); 10] = [
    (
        "transitions",
        "ts_ms\tgroup\tphase\tround\ttree\tevent\tfrom\tto",
        0,
    ),
    (
        "counters",
        "tree\tphase\tdefinition\tcalls\thits\tmisses\tcycles\tstored\tnever_reused\tbytes\tself_ms\tdist_64\tdist_1k\tdist_16k\tdist_more",
        3,
    ),
    (
        "calls",
        "tree\tphase\tcaller\tcallee\tcalls\tincl_ms\tself_ms\tcycle_hits",
        4,
    ),
    ("stacks", "tree\tstack\tself_ms", 2),
    ("selects", "tree\tpattern\tcalls\tscanned\tmatched", 2),
    ("kills", "tree\tphase\tcause\tspent\tbudget", 0),
    (
        "memory",
        "ts_ms\trss_bytes\tfootprint_bytes\tmemo_entries\tmemo_bytes",
        0,
    ),
    ("checkpoints", "group\tmachine\tphase\tat\tdirty\tedges", 0),
    (
        "vm",
        "group\tphase\tround\ttree\toutcome\tsteps\tcalls\thits\tmisses\tmemo_entries",
        0,
    ),
    ("trace", "", 0),
];

pub struct Tsv {
    start: Instant,
    files: Mutex<Vec<BufWriter<File>>>,
    pub(crate) memo: [AtomicI64; 2],
    pub(crate) trace: Vec<Selector>,
    pub(crate) firings: Mutex<FxHashMap<String, u32>>,
}

impl Tsv {
    pub fn new(dir: &Path, sample: Duration, trace: &str) -> std::io::Result<Arc<Self>> {
        let trace = trace
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(Selector::parse)
            .collect::<std::io::Result<_>>()?;
        std::fs::create_dir_all(dir)?;
        let mut files = Vec::new();
        for (name, header, _) in STREAMS {
            let mut w =
                BufWriter::with_capacity(1 << 16, File::create(dir.join(format!("{name}.tsv")))?);
            if !header.is_empty() {
                writeln!(w, "{header}")?;
            }
            files.push(w);
        }
        let tsv = Arc::new(Self {
            start: Instant::now(),
            files: Mutex::new(files),
            memo: Default::default(),
            trace,
            firings: Mutex::default(),
        });
        let weak = Arc::downgrade(&tsv);
        std::thread::spawn(move || sample_every(&weak, sample));
        Ok(tsv)
    }

    pub fn flush(&self) {
        self.write(&[], true);
    }

    pub(crate) fn ms(&self) -> f64 {
        self.start.elapsed().as_secs_f64() * 1e3
    }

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

impl Drop for Tsv {
    fn drop(&mut self) {
        self.flush();
    }
}

impl std::fmt::Debug for Tsv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tsv").finish_non_exhaustive()
    }
}

impl PartialEq for Tsv {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for Tsv {}

fn sample_every(tsv: &Weak<Tsv>, every: Duration) {
    loop {
        std::thread::sleep(every);
        let Some(tsv) = tsv.upgrade() else { return };
        let (rss, footprint) = usage();
        let row = format!(
            "{:.3}\t{rss}\t{footprint}\t{}\t{}\n",
            tsv.ms(),
            tsv.memo[0].load(Ordering::Relaxed),
            tsv.memo[1].load(Ordering::Relaxed)
        );
        tsv.write(&[(Stream::Memory, &row)], true);
    }
}

pub(crate) struct Selector {
    phase: Option<String>,
    tree: Option<String>,
    node: Option<u32>,
}

impl Selector {
    fn parse(text: &str) -> std::io::Result<Self> {
        let parsed = text.split_once(':').and_then(|(phase, rest)| {
            let (tree, node) = rest.rsplit_once(':')?;
            let any = |part: &str| (part != "*").then(|| part.to_string());
            let node = match node {
                "*" => None,
                n => Some(n.parse().ok()?),
            };
            Some(Self {
                phase: any(phase),
                tree: any(tree),
                node,
            })
        });
        parsed.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("trace selector {text:?} is not <phase>:<tree label>:<node>"),
            )
        })
    }

    pub(crate) fn selects(&self, phase: &str, tree: &str, node: u32) -> bool {
        self.phase.as_deref().is_none_or(|p| p == phase)
            && self.tree.as_deref().is_none_or(|t| t == tree)
            && self.node.is_none_or(|n| n == node)
    }
}

#[cfg(target_os = "macos")]
fn usage() -> (u64, u64) {
    use libproc::pid_rusage::{RUsageInfoV2, pidrusage};
    pidrusage::<RUsageInfoV2>(std::process::id() as i32)
        .map_or((0, 0), |u| (u.ri_resident_size, u.ri_phys_footprint))
}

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
