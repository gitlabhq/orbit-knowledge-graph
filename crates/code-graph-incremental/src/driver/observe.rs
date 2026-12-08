use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use tree_vm::{Event, Observer, Outcome};

const STREAMS: [(&str, &str); 4] = [
    (
        "rows",
        "phase\tfile\tname\toutcome\tkey\treads\tsize\tself_ns",
    ),
    ("phases", "phase\tns\titems\treruns\trows\tedges"),
    ("kills", "file\treason\tlabel\taxis\tspent\tlimit"),
    (
        "rules",
        "phase\tfile\tpass\trule\tattempts\tmatches\tbuilds\tmatch_ns\tbuild_ns",
    ),
];

/// Writes every engine event as one line of `rows.tsv`, `phases.tsv`, `kills.tsv` or `rules.tsv` in a directory.
pub struct Tsv(Mutex<[BufWriter<File>; 4]>);

impl Tsv {
    pub fn new(dir: &Path) -> std::io::Result<Arc<Self>> {
        std::fs::create_dir_all(dir)?;
        let open = |(name, header): (&str, &str)| -> std::io::Result<BufWriter<File>> {
            let mut w = BufWriter::new(File::create(dir.join(format!("{name}.tsv")))?);
            writeln!(w, "{header}")?;
            Ok(w)
        };
        let [a, b, c, d] = STREAMS;
        Ok(Arc::new(Tsv(Mutex::new([
            open(a)?,
            open(b)?,
            open(c)?,
            open(d)?,
        ]))))
    }

    pub fn flush(&self) -> std::io::Result<()> {
        let mut files = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        files.iter_mut().try_for_each(|f| f.flush())
    }
}

impl Observer for Tsv {
    fn on(&self, e: Event<'_>) {
        let mut files = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = match e {
            Event::Evaluated {
                phase,
                file,
                name,
                sizes: [key, reads, size],
                ns,
                outcome,
            } => {
                let outcome = match outcome {
                    Outcome::Hit => "hit",
                    Outcome::Miss => "miss",
                    Outcome::Cycle => "cycle",
                };
                writeln!(
                    files[0],
                    "{phase}\t{file}\t{name}\t{outcome}\t{key}\t{reads}\t{size}\t{ns}"
                )
            }
            Event::Phase { phase, ns, counts } => {
                let [items, reruns, rows, edges] = counts;
                writeln!(
                    files[1],
                    "{phase}\t{ns}\t{items}\t{reruns}\t{rows}\t{edges}"
                )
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
            Event::Killed(s) => writeln!(
                files[2],
                "{}\t{}\t{}\t{:?}\t{}\t{}",
                s.name, s.reason, s.label, s.axis, s.spent, s.limit
            ),
        };
    }
}
