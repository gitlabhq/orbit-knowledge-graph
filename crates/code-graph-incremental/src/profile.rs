use std::collections::hash_map::{Entry, HashMap};
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::Serialize;
use serde_json::{Value, json};
use tree_vm_next::{Event, MemorySnapshot, Receiver};

const OUTCOMES: [&str; 4] = ["hit", "miss", "cycle", "gated"];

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
        self.write("stages", &json!({"family": family, "stage": stage, "ns": ns, "files": files, "skipped": skipped}));
    }

    pub fn write_memory(&self, family: &str, snap: &MemorySnapshot) {
        self.tag("memory", family, None, snap);
    }

    pub fn drain(&self, family: &str, rx: Receiver<Event>) -> DrainSummary {
        let mut summary = DrainSummary::default();
        for ev in rx {
            match ev {
                ev @ Event::PhaseEnd { .. } => {
                    self.tag("phases", family, None, ev);
                    let _ = self.flush();
                }
                Event::SstOp(body) => self.tag("sst", family, None, body),
                Event::EvalSummary { phase, rows } => {
                    for (func, o, calls, ns) in rows {
                        let outcome = OUTCOMES.get(o as usize).copied().unwrap_or("other");
                        self.write("evals", &json!({"family": family, "phase": phase, "func": func, "outcome": outcome, "calls": calls, "ns": ns}));
                    }
                }
                Event::PhaseProfile {
                    phase,
                    natives,
                    caches,
                    slow_items,
                    call_stacks,
                } => {
                    for (native, calls, ns) in natives {
                        self.write("natives", &json!({"family": family, "phase": phase, "native": native, "calls": calls, "ns": ns}));
                    }
                    for body in caches {
                        self.tag("caches", family, Some(&phase), body);
                    }
                    for (item, ns) in slow_items {
                        self.write("slow_items", &json!({"family": family, "phase": phase, "item": item, "ns": ns, "reason": Value::Null}));
                    }
                    for (stack, calls, ns) in call_stacks {
                        self.write("callgraph", &json!({"family": family, "phase": phase, "stack": stack, "calls": calls, "ns": ns}));
                        if calls > 0 {
                            self.write_raw(
                                "calls.folded",
                                &format!("{family};{phase};{stack} {calls}"),
                            );
                        }
                    }
                }
                Event::ItemCut {
                    phase,
                    item,
                    reason,
                    ms,
                } => {
                    self.write("slow_items", &json!({"family": family, "phase": phase, "item": item, "ns": ms.saturating_mul(1_000_000), "reason": reason}));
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
                Event::Lap { .. } => {}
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
