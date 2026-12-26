use std::collections::hash_map::{Entry, HashMap};
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::Serialize;
use serde_json::{Value, json};
use tree_vm_next::{Event, MemorySnapshot, Receiver};

const OUTCOMES: [&str; 4] = ["hit", "miss", "cycle", "gated"];

pub fn os_rss_bytes() -> u64 {
    let Ok(pid) = sysinfo::get_current_pid() else {
        return 0;
    };
    let mut sys = sysinfo::System::new();
    sys.refresh_processes_specifics(
        sysinfo::ProcessesToUpdate::Some(&[pid]),
        false,
        sysinfo::ProcessRefreshKind::nothing().with_memory(),
    );
    sys.process(pid).map_or(0, sysinfo::Process::memory)
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DrainSummary {
    pub completed_phase: usize,
    pub aborted: bool,
}

#[derive(Serialize)]
struct Tagged<'a, T> {
    family: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    phase: Option<&'a str>,
    #[serde(flatten)]
    body: T,
}

pub struct ProfileWriter {
    dir: PathBuf,
    files: Mutex<HashMap<&'static str, BufWriter<File>>>,
}

impl ProfileWriter {
    pub fn create(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            files: Mutex::default(),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn write(&self, key: &'static str, row: &impl Serialize) {
        let mut g = self.files.lock().expect("profile lock");
        let w = match g.entry(key) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => match File::create(self.dir.join(format!("{key}.jsonl"))) {
                Ok(f) => e.insert(BufWriter::new(f)),
                Err(_) => return,
            },
        };
        let _ = serde_json::to_writer(&mut *w, row);
        let _ = w.write_all(b"\n");
    }

    pub fn write_raw(&self, file: &'static str, line: &str) {
        let mut g = self.files.lock().expect("profile lock");
        let w = match g.entry(file) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => match File::create(self.dir.join(file)) {
                Ok(f) => e.insert(BufWriter::new(f)),
                Err(_) => return,
            },
        };
        let _ = w.write_all(line.as_bytes());
        let _ = w.write_all(b"\n");
    }

    fn tag<T: Serialize>(&self, key: &'static str, family: &str, phase: Option<&str>, body: T) {
        self.write(
            key,
            &Tagged {
                family,
                phase,
                body,
            },
        );
    }

    pub fn write_meta(&self, meta: &impl Serialize) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(meta).map_err(io::Error::other)?;
        fs::write(self.dir.join("meta.json"), bytes)
    }

    pub fn write_stage(
        &self,
        family: Option<&str>,
        stage: &str,
        ns: u64,
        files: usize,
        skipped: usize,
    ) {
        let os_rss_bytes = os_rss_bytes();
        self.write(
            "stages",
            &json!({"family": family, "stage": stage, "ns": ns, "files": files, "skipped": skipped, "os_rss_bytes": os_rss_bytes}),
        );
    }

    pub fn write_memory(&self, family: &str, snap: &MemorySnapshot) {
        self.write_memory_at(family, "end", Some(snap));
    }

    pub fn write_memory_at(&self, family: &str, stage: &str, snap: Option<&MemorySnapshot>) {
        let rss = os_rss_bytes();
        let accounted = snap.map_or(0, MemorySnapshot::accounted_bytes) as u64;
        let unattributed = rss.saturating_sub(accounted);
        self.write(
            "memory",
            &json!({
                "family": family,
                "stage": stage,
                "os_rss_bytes": rss,
                "accounted_bytes": accounted,
                "unattributed_bytes": unattributed,
                "snapshot": snap,
            }),
        );
    }

    pub fn drain(&self, family: &str, rx: Receiver<Event>) -> DrainSummary {
        let mut summary = DrainSummary::default();
        let mut calls: HashMap<(String, String, u8), (u64, u64)> = HashMap::new();
        let mut leaves: HashMap<(String, String), (u64, u64)> = HashMap::new();
        let mut stacks: HashMap<(String, String), (u64, u64)> = HashMap::new();
        for ev in rx {
            match ev {
                ev @ Event::PhaseEnd { .. } => {
                    self.tag("phases", family, None, ev);
                    let _ = self.flush();
                }
                Event::SstOp(body) => self.tag("sst", family, None, body),
                Event::Call {
                    phase,
                    func,
                    stack,
                    outcome,
                    calls: c,
                    ns,
                } => {
                    if !stack.is_empty() {
                        let se = stacks.entry((phase.clone(), stack)).or_default();
                        se.0 += c;
                        se.1 += ns;
                    }
                    let e = calls.entry((phase, func, outcome)).or_default();
                    e.0 += c;
                    e.1 += ns;
                }
                Event::Leaf {
                    phase,
                    native,
                    stack,
                    calls: c,
                    ns,
                } => {
                    if !stack.is_empty() {
                        let se = stacks.entry((phase.clone(), stack)).or_default();
                        se.0 += c;
                        se.1 += ns;
                    }
                    let e = leaves.entry((phase, native)).or_default();
                    e.0 += c;
                    e.1 += ns;
                }
                Event::Cache { phase, snap } => self.tag("caches", family, Some(&phase), snap),
                Event::Table { phase, stats } => self.tag("tables", family, Some(&phase), stats),
                Event::Memory { phase, snap } => self.write_memory_at(family, &phase, Some(&snap)),
                Event::Item {
                    phase,
                    item,
                    reason,
                    ns,
                } => {
                    let r = if reason.is_empty() {
                        Value::Null
                    } else {
                        Value::String(reason.to_owned())
                    };
                    self.write("slow_items", &json!({"family": family, "phase": phase, "item": item, "ns": ns, "reason": r}));
                }
                Event::Halted {
                    completed_phase,
                    aborted,
                } => {
                    summary = DrainSummary {
                        completed_phase,
                        aborted,
                    };
                }
            }
        }
        for ((phase, func, o), (c, ns)) in calls {
            let outcome = OUTCOMES.get(o as usize).copied().unwrap_or("other");
            self.write("evals", &json!({"family": family, "phase": phase, "func": func, "outcome": outcome, "calls": c, "ns": ns}));
        }
        for ((phase, native), (c, ns)) in leaves {
            self.write(
                "natives",
                &json!({"family": family, "phase": phase, "native": native, "calls": c, "ns": ns}),
            );
        }
        let mut call_stacks: Vec<_> = stacks
            .into_iter()
            .map(|((phase, stack), (c, ns))| (phase, stack, c, ns))
            .collect();
        call_stacks.sort_unstable_by(|a, b| b.3.cmp(&a.3).then_with(|| b.2.cmp(&a.2)));
        for (phase, stack, c, ns) in call_stacks {
            self.write(
                "callgraph",
                &json!({"family": family, "phase": phase, "stack": stack, "calls": c, "ns": ns}),
            );
            if c > 0 {
                self.write_raw("calls.folded", &format!("{family};{phase};{stack} {c}"));
            }
        }
        summary
    }

    pub fn flush(&self) -> io::Result<()> {
        for w in self.files.lock().expect("profile lock").values_mut() {
            w.flush()?;
        }
        Ok(())
    }
}
