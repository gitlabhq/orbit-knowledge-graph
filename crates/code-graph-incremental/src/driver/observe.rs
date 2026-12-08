use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use rustc_hash::FxHashMap;
use tree_vm::{Event, Observer, Outcome, intern, resolve};

const STREAMS: [(&str, &str); 6] = [
    (
        "rows",
        "phase\tfile\tname\tid\tkey\treads\tsize\titerations\tmembers\tself_ns\tkids",
    ),
    ("phases", "phase\tns\titems\treruns\trows\tedges\tfile"),
    ("kills", "file\treason\tlabel\taxis\tspent\tlimit"),
    (
        "rules",
        "phase\tfile\tpass\trule\tattempts\tmatches\tbuilds\tmatch_ns\tbuild_ns",
    ),
    ("reruns", "phase\tfile\tcause\tedge"),
    (
        "names",
        "phase\tname\toutcome\tcalls\tself_ns\tkey\treads\tsize",
    ),
];

type Totals = FxHashMap<(u32, u32, &'static str), [u64; 5]>;

/// Writes one line per memo miss to `rows.tsv` (the row graph: `kids` are child row ids, `id` is empty for rows not stored), and per rule, rerun, phase and kill. Every call is summed per (phase, name, outcome) in memory and drained to `names.tsv` on every phase event, so a killed run keeps its data up to the last second.
pub struct Tsv(Mutex<([BufWriter<File>; 6], Totals)>);

impl Tsv {
    pub fn new(dir: &Path) -> std::io::Result<Arc<Self>> {
        std::fs::create_dir_all(dir)?;
        let open = |(name, header): (&str, &str)| -> std::io::Result<BufWriter<File>> {
            let mut w = BufWriter::new(File::create(dir.join(format!("{name}.tsv")))?);
            writeln!(w, "{header}")?;
            Ok(w)
        };
        let [a, b, c, d, e, f] = STREAMS.map(open);
        let files = [a?, b?, c?, d?, e?, f?];
        Ok(Arc::new(Tsv(Mutex::new((files, Totals::default())))))
    }

    pub fn flush(&self) -> std::io::Result<()> {
        let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (files, totals) = &mut *guard;
        drain(files, totals)
    }
}

fn drain(files: &mut [BufWriter<File>; 6], totals: &mut Totals) -> std::io::Result<()> {
    for ((phase, name, outcome), [calls, ns, key, reads, size]) in totals.drain() {
        let (phase, name) = (resolve(phase), resolve(name));
        writeln!(
            files[5],
            "{phase}\t{name}\t{outcome}\t{calls}\t{ns}\t{key}\t{reads}\t{size}"
        )?;
    }
    files.iter_mut().try_for_each(|f| f.flush())
}

impl Observer for Tsv {
    fn on(&self, e: Event<'_>) {
        let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (files, totals) = &mut *guard;
        let _ = match e {
            Event::Evaluated {
                phase,
                file,
                name,
                sizes: [key, reads, size, iterations, members],
                ns,
                outcome,
                id,
                kids,
            } => {
                let outcome = match outcome {
                    Outcome::Hit => "hit",
                    Outcome::Miss => "miss",
                    Outcome::Cycle => "cycle",
                };
                let t = (totals.entry((intern(phase), intern(name), outcome))).or_default();
                let add = [1, ns, key as u64, reads as u64, size as u64];
                t.iter_mut().zip(add).for_each(|(a, b)| *a += b);
                if outcome != "miss" {
                    return;
                }
                let w = &mut files[0];
                let _ = write!(w, "{phase}\t{file}\t{name}\t");
                if id != u32::MAX {
                    let _ = write!(w, "{id}");
                }
                let _ = write!(
                    w,
                    "\t{key}\t{reads}\t{size}\t{iterations}\t{members}\t{ns}\t"
                );
                for (i, k) in kids.iter().enumerate() {
                    let _ = write!(w, "{}{k}", if i == 0 { "" } else { "," });
                }
                writeln!(w)
            }
            Event::Phase {
                phase,
                file,
                ns,
                counts,
            } => {
                let [items, reruns, rows, edges] = counts;
                let _ = writeln!(
                    files[1],
                    "{phase}\t{ns}\t{items}\t{reruns}\t{rows}\t{edges}\t{file}"
                );
                drain(files, totals)
            }
            Event::Rule {
                phase,
                file,
                pass,
                rule,
                counts: [attempts, matches, builds],
                ns: [matched, built],
            } => writeln!(
                files[3],
                "{phase}\t{file}\t{pass}\t{}\t{attempts}\t{matches}\t{builds}\t{matched}\t{built}",
                rule.escape_debug()
            ),
            Event::Rerun([phase, file, cause, edge]) => {
                writeln!(files[4], "{phase}\t{file}\t{cause}\t{edge}")
            }
            Event::Killed(s) => writeln!(
                files[2],
                "{}\t{}\t{}\t{:?}\t{}\t{}",
                s.name, s.reason, s.label, s.axis, s.spent, s.limit
            ),
        };
    }
}
