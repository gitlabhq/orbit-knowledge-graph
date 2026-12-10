use std::fs::{File, create_dir_all};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rustc_hash::FxHashMap;
use tree_vm_next::ir::{Event, EventSink, OutputSink};
use tree_vm_next::val::{intern, resolve};

pub fn rss_mb() -> u64 {
    let pid = std::process::id().to_string();
    std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok()?.trim().parse::<u64>().ok())
        .map_or(0, |kb| kb / 1024)
}

#[derive(Default)]
pub struct VecSink(pub Mutex<Vec<u8>>);

impl OutputSink for VecSink {
    fn write_bytes(&self, bytes: &[u8]) {
        self.0.lock().expect("sink").extend_from_slice(bytes);
    }
}

pub struct FileSink(Mutex<BufWriter<File>>);

impl FileSink {
    pub fn create(path: &Path) -> io::Result<Self> {
        Ok(Self(Mutex::new(BufWriter::with_capacity(
            256 * 1024,
            File::create(path)?,
        ))))
    }
    pub fn flush(&self) -> io::Result<()> {
        self.0.lock().expect("sink").flush()
    }
}

impl OutputSink for FileSink {
    fn write_bytes(&self, bytes: &[u8]) {
        let _ = self.0.lock().expect("sink").write_all(bytes);
    }
}

type EvalAgg = FxHashMap<(u32, u32, u8), (u64, u64)>;

pub struct TsvEventSink {
    phases: Mutex<BufWriter<File>>,
    laps: Mutex<BufWriter<File>>,
    evals: Mutex<EvalAgg>,
    evals_path: PathBuf,
}

impl TsvEventSink {
    pub fn new(dir: &Path) -> io::Result<Self> {
        create_dir_all(dir)?;
        let mut phases = BufWriter::new(File::create(dir.join("phases.tsv"))?);
        writeln!(
            phases,
            "phase\tmode\titems\tlaps\tedges\tmemos\thits\tmisses\tcycles\trss_mb\tms"
        )?;
        let mut laps = BufWriter::new(File::create(dir.join("laps.tsv"))?);
        writeln!(laps, "phase\tlap\tstale\tflips\tms")?;
        Ok(Self {
            phases: Mutex::new(phases),
            laps: Mutex::new(laps),
            evals: Mutex::new(FxHashMap::default()),
            evals_path: dir.join("evals.tsv"),
        })
    }

    pub fn flush(&self) -> io::Result<()> {
        self.phases.lock().expect("phases").flush()?;
        self.laps.lock().expect("laps").flush()?;
        let mut w = BufWriter::new(File::create(&self.evals_path)?);
        writeln!(w, "phase\tfunc\toutcome\tcalls\tms")?;
        let mut rows: Vec<_> = self
            .evals
            .lock()
            .expect("evals")
            .iter()
            .map(|(&(p, f, o), &(c, ns))| (resolve(p), resolve(f), o, c, ns))
            .collect();
        rows.sort_by_key(|a| std::cmp::Reverse(a.4));
        for (p, f, o, c, ns) in rows {
            let tag = match o {
                0 => "hit",
                1 => "miss",
                _ => "cycle",
            };
            writeln!(w, "{p}\t{f}\t{tag}\t{c}\t{:.3}", ns as f64 / 1e6)?;
        }
        w.flush()
    }
}

impl EventSink for TsvEventSink {
    fn on(&self, event: Event<'_>) {
        match event {
            Event::PhaseEnd {
                phase,
                mode,
                items,
                laps,
                edges,
                memos,
                hits,
                misses,
                cycles,
                ns,
            } => {
                let mut w = self.phases.lock().expect("phases");
                let _ = writeln!(
                    w,
                    "{phase}\t{mode}\t{items}\t{laps}\t{edges}\t{memos}\t{hits}\t{misses}\t{cycles}\t{}\t{:.3}",
                    rss_mb(),
                    ns as f64 / 1e6
                );
                let _ = w.flush();
            }
            Event::Lap {
                phase,
                lap,
                stale,
                flips,
                ns,
            } => {
                let mut w = self.laps.lock().expect("laps");
                let _ = writeln!(
                    w,
                    "{phase}\t{lap}\t{stale}\t{flips}\t{:.3}",
                    ns as f64 / 1e6
                );
                let _ = w.flush();
            }
            Event::EvalSummary { phase, rows } => {
                let p = intern(phase);
                let mut map = self.evals.lock().expect("evals");
                for &(f, o, calls, ns) in rows {
                    let e = map.entry((p, f, o)).or_default();
                    e.0 += calls;
                    e.1 += ns;
                }
            }
            Event::ItemCut {
                phase,
                file,
                reason,
                ms,
            } => {
                let mut w = self.laps.lock().expect("laps");
                let _ = writeln!(w, "{phase}\tCUT:{reason}\t{file}\t0\t{ms}");
                let _ = w.flush();
            }
        }
    }
}
