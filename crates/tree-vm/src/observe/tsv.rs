use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

use super::{Event, Observer};

const STREAMS: [(&str, &str); 5] = [
    ("plan", "group\tat\tparent\tkind\tname"),
    ("nodes", "ts_ms\tgroup\tat\tname\telapsed_us"),
    ("tasks", "ts_ms\tgroup\tat\tname\ttree\telapsed_us"),
    ("kills", "ts_ms\tgroup\tstop"),
    ("memory", "ts_ms\trss_bytes\tfootprint_bytes"),
];

/// Writes plan node timings, per-task timings, kills and memory samples as TSV streams, flushed every sample.
pub struct Tsv {
    start: Instant,
    state: Mutex<State>,
}

struct State {
    files: Vec<BufWriter<File>>,
    names: FxHashMap<(Box<str>, u32), Box<str>>,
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
            state: Mutex::new(State {
                files,
                names: FxHashMap::default(),
            }),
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
        let ts = self.ms();
        let mut state = self.state();
        let State { files, names } = &mut *state;
        let _ = match e {
            Event::Plan {
                at,
                parent,
                kind,
                name,
            } => {
                names.insert((group.into(), at), name.into());
                let parent = parent.map_or(String::new(), |p| p.to_string());
                writeln!(files[0], "{group}\t{at}\t{parent}\t{kind}\t{name}")
            }
            Event::Node { at, tree, elapsed } => {
                let name = names.get(&(group.into(), at)).map_or("", |n| n);
                let us = elapsed.as_micros();
                match tree {
                    "" => writeln!(files[1], "{ts:.3}\t{group}\t{at}\t{name}\t{us}"),
                    tree => writeln!(files[2], "{ts:.3}\t{group}\t{at}\t{name}\t{tree}\t{us}"),
                }
            }
            Event::Killed(stop) => writeln!(files[3], "{ts:.3}\t{group}\t{stop}"),
            _ => Ok(()),
        };
    }
}

impl Drop for Tsv {
    fn drop(&mut self) {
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
        let _ = writeln!(self.state().files[4], "{ts:.3}\t{rss}\t{footprint}");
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
