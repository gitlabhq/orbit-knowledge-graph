use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use std::cell::RefCell;
use std::sync::atomic::{AtomicI64, Ordering};

use rustc_hash::FxHashMap;
use thread_local::ThreadLocal;

use super::{Event, MemoOp, Observer};

const STREAMS: [(&str, &str); 7] = [
    ("plan", "group\tat\tname"),
    ("ran", "ts_ms\tgroup\tat\tpart\tpass\tns"),
    ("requeued", "ts_ms\tgroup\tat\tpart\tpass\tby"),
    ("built", "ts_ms\tgroup\tres\tpart\twhy"),
    ("released", "ts_ms\tgroup\tres\tpart\tbytes"),
    ("kills", "ts_ms\tgroup\tstop"),
    (
        "memory",
        "ts_ms\trss_bytes\tfootprint_bytes\tmemo_entries\tmemo_bytes",
    ),
];

/// Writes the plan, partition calls, requeues, derived builds and releases, kills and memory
/// samples as TSV streams, flushed every sample.
pub struct Tsv {
    start: Instant,
    state: Mutex<State>,
    dir: std::path::PathBuf,
    live: [AtomicI64; 2],
    threads: ThreadLocal<RefCell<Vm>>,
}

/// One thread's VM counts: per function or rule, and the memo bytes the open tree holds.
#[derive(Default)]
struct Vm {
    rows: FxHashMap<usize, (String, [u64; COLUMNS.len()])>,
    live: [i64; 2],
}

const COLUMNS: [&str; 12] = [
    "calls", "hits", "misses", "cycles", "stored", "bytes", "slot_b", "key_b", "vals_b", "deps_b",
    "reads_b", "deps",
];

struct State {
    files: Vec<BufWriter<File>>,
}

impl Tsv {
    pub fn new(dir: &Path, sample: Duration) -> std::io::Result<Arc<Self>> {
        std::fs::create_dir_all(dir)?;
        let mut files = Vec::new();
        for (name, header) in STREAMS {
            let mut w = BufWriter::new(File::create(dir.join(format!("{name}.tsv")))?);
            writeln!(w, "{header}")?;
            files.push(w);
        }
        let tsv = Arc::new(Self {
            start: Instant::now(),
            state: Mutex::new(State { files }),
            dir: dir.to_path_buf(),
            live: Default::default(),
            threads: ThreadLocal::new(),
        });
        let weak = Arc::downgrade(&tsv);
        std::thread::spawn(move || sample_every(&weak, sample));
        Ok(tsv)
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn ms(&self) -> f64 {
        self.start.elapsed().as_secs_f64() * 1e3
    }

    pub fn flush(&self) {
        for w in &mut self.state().files {
            let _ = w.flush();
        }
    }
}

impl Observer for Tsv {
    fn on(&self, group: &str, e: Event<'_>) {
        if self.vm(e) {
            return;
        }
        let ts = self.ms();
        let mut state = self.state();
        let files = &mut state.files;
        let _ = match e {
            Event::Plan { at, name } => writeln!(files[0], "{group}\t{at}\t{name}"),
            Event::Ran {
                node,
                part,
                pass,
                ns,
            } => {
                writeln!(files[1], "{ts:.3}\t{group}\t{node}\t{part}\t{pass}\t{ns}")
            }
            Event::Requeued {
                node,
                part,
                pass,
                by,
            } => {
                writeln!(files[2], "{ts:.3}\t{group}\t{node}\t{part}\t{pass}\t{by:?}")
            }
            Event::Built { res, part, why } => {
                writeln!(files[3], "{ts:.3}\t{group}\t{res:?}\t{part}\t{why:?}")
            }
            Event::Released { res, part, bytes } => {
                writeln!(files[4], "{ts:.3}\t{group}\t{res:?}\t{part}\t{bytes}")
            }
            Event::Killed(stop) => writeln!(files[5], "{ts:.3}\t{group}\t{stop}"),
            _ => Ok(()),
        };
    }
}

impl Tsv {
    /// Counts a VM event on its thread; true when `e` was one.
    fn vm(&self, e: Event<'_>) -> bool {
        let mut vm = self.threads.get_or_default().borrow_mut();
        let mut row = |name: &str, f: &dyn Fn(&mut [u64; COLUMNS.len()])| {
            let at = name.as_ptr() as usize;
            f(&mut vm
                .rows
                .entry(at)
                .or_insert_with(|| (name.into(), [0; COLUMNS.len()]))
                .1);
        };
        match e {
            Event::Call {
                name, begin: true, ..
            } => row(name, &|r| r[0] += 1),
            Event::Memo { name, op, .. } => {
                let at = match op {
                    MemoOp::Hit => 1,
                    MemoOp::Miss => 2,
                    MemoOp::Busy => 3,
                };
                row(name, &|r| r[at] += 1)
            }
            Event::Rule { src, fired } => match fired {
                None => row(src, &|r| r[0] += 1),
                Some(f) => row(src, &|r| r[1] += u64::from(f)),
            },
            Event::Stored {
                name, bytes, deps, ..
            } => {
                let total: usize = bytes.iter().sum();
                row(name, &|r| {
                    r[4] += 1;
                    r[5] += total as u64;
                    (0..5).for_each(|i| r[6 + i] += bytes[i] as u64);
                    r[11] += deps as u64;
                });
                vm.live[0] += 1;
                vm.live[1] += total as i64;
                self.live[0].fetch_add(1, Ordering::Relaxed);
                self.live[1].fetch_add(total as i64, Ordering::Relaxed);
            }
            Event::Tree { .. } => {
                for (at, n) in std::mem::take(&mut vm.live).into_iter().enumerate() {
                    self.live[at].fetch_sub(n, Ordering::Relaxed);
                }
            }
            Event::Call { .. } => {}
            _ => return false,
        }
        true
    }
}

impl Drop for Tsv {
    fn drop(&mut self) {
        let mut rows: FxHashMap<String, [u64; COLUMNS.len()]> = FxHashMap::default();
        for vm in self.threads.iter_mut() {
            for (name, r) in vm.get_mut().rows.values() {
                let sum = rows.entry(name.clone()).or_insert([0; COLUMNS.len()]);
                sum.iter_mut().zip(r).for_each(|(s, n)| *s += n);
            }
        }
        if let Ok(f) = File::create(self.dir.join("counters.tsv")) {
            let mut w = BufWriter::new(f);
            let _ = writeln!(w, "definition\t{}", COLUMNS.join("\t"));
            for (name, r) in rows {
                let name = name.replace(['\t', '\n'], " ");
                let r: Vec<String> = r.iter().map(u64::to_string).collect();
                let _ = writeln!(w, "{name}\t{}", r.join("\t"));
            }
        }
        self.sample();
        self.flush();
    }
}

fn sample_every(tsv: &Weak<Tsv>, every: Duration) {
    loop {
        std::thread::sleep(every);
        let Some(tsv) = tsv.upgrade() else { return };
        tsv.sample();
        tsv.flush();
    }
}

impl Tsv {
    fn sample(&self) {
        let (rss, footprint) = usage();
        let ts = self.ms();
        let [entries, bytes] = self.live.each_ref().map(|n| n.load(Ordering::Relaxed));
        let _ = writeln!(
            self.state().files[6],
            "{ts:.3}\t{rss}\t{footprint}\t{entries}\t{bytes}"
        );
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
