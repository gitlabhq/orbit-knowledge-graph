mod repository;

pub use repository::{Options, WORKER_STACK_BYTES, repository};
pub use tree_vm::Report;

use orbit_utils::vfs::{Decision, File, Vfs};
use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm::ext::{Content, Input, Stop};
use tree_vm::{Engine, Event, Fingerprint, Meter, Session};

use crate::error::Error;
use crate::frontend::project::ProjectTree;
use crate::language::Language;

const PROJECT: &[&str] = &["project"];

pub fn candidates(
    repository: &Vfs<()>,
    max_files: usize,
) -> impl Iterator<Item = &File<'static, ()>> {
    repository
        .files()
        .filter(|file| file.keeps() && Language::from_path(&file.path).is_some())
        .take(if max_files == 0 {
            usize::MAX
        } else {
            max_files
        })
}

/// TSV observer writing to `dir`, sampled every `CGI_OBSERVE_SAMPLE_MS` and tracing `CGI_TRACE`.
#[cfg(feature = "profile")]
pub fn observe(dir: &std::path::Path) -> std::io::Result<std::sync::Arc<dyn tree_vm::Observer>> {
    let every = std::env::var("CGI_OBSERVE_SAMPLE_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let trace = std::env::var("CGI_TRACE").unwrap_or_default();
    Ok(tree_vm::Tsv::new(
        dir,
        std::time::Duration::from_millis(every),
        &trace,
    )?)
}

/// The grammar `family`'s engine parses `path` with, if it parses it at all.
pub fn grammar(family: &str, path: &str) -> Option<&'static str> {
    (Language::from_path(path).filter(|l| l.group() == family)).map(Language::name)
}

/// Every input the session holds: those with a tree and those that failed.
pub fn names(session: &Session) -> impl Iterator<Item = &str> {
    (session.tree_names()).chain(session.failures().iter().map(|f| f.name.as_str()))
}

/// A print of a file's bytes, for clients with no cheaper print of their own.
pub fn content_print(repository: &Vfs<()>, path: &str) -> Fingerprint {
    Fingerprint::of(&repository.read(path).unwrap_or_default())
}

/// Runs `family`'s engine over `repository`, reading only the files whose `print` `session` has not seen.
pub fn index(
    engine: &Engine,
    family: &str,
    session: Session,
    repository: &Vfs<()>,
    print: &dyn Fn(&Vfs<()>, &str) -> Fingerprint,
    run: &Meter,
) -> Result<(Session, Report), Error> {
    let entries: Vec<(String, Fingerprint)> = (repository.files())
        .map(|file| (file.path.to_string(), print(repository, &file.path)))
        .collect();
    let stale: Vec<String> = (entries.iter())
        .filter(|(name, print)| session.stale(name, *print))
        .map(|(name, _)| name.clone())
        .collect();
    let held = intake(engine, family, repository, &entries, &stale)?;
    let inputs: Vec<Input<'_>> = held.iter().map(Held::input).collect();
    let fresh = session.is_empty();
    let source = |name: &str| repository.read(name).ok().map(|bytes| bytes.to_vec());
    engine
        .run(session, &inputs, &source, run)
        .map_err(|killed| match fresh {
            true => Error::Killed(killed),
            false => Error::Reindex {
                cause: Box::new(Error::Killed(killed)),
            },
        })
}

struct Held<'a> {
    name: &'a str,
    grammar: Option<&'static str>,
    print: Fingerprint,
    bytes: u64,
    manifest: bool,
    skipped: Option<String>,
}

impl Held<'_> {
    fn input(&self) -> Input<'_> {
        Input {
            name: self.name,
            grammar: self.grammar,
            sets: if self.manifest { PROJECT } else { &[] },
            print: self.print,
            bytes: self.bytes,
            content: match &self.skipped {
                Some(reason) => Content::Skipped(reason),
                None => Content::Unread,
            },
        }
    }
}

/// Picks each entry's grammar and whether it is skipped: the first `max_inputs` code
/// files parse, and manifests join the project set until their bytes pass the cap.
fn intake<'a>(
    engine: &Engine,
    family: &str,
    repository: &Vfs<()>,
    entries: &'a [(String, Fingerprint)],
    stale: &[String],
) -> Result<Vec<Held<'a>>, Error> {
    let mut manifests = ProjectTree::default();
    manifests.load(&|name| engine.setting(name))?;
    let files: FxHashMap<&str, &File<'static, ()>> =
        (repository.files()).map(|f| (f.path.as_ref(), f)).collect();
    let stale: FxHashSet<&str> = stale.iter().map(String::as_str).collect();
    let config = engine.config();
    let mut room = match config.max_inputs {
        0 => usize::MAX,
        n => n,
    };
    let (cap, mut bytes, mut capped) = (config.max_set_input_bytes, 0u64, false);
    let mut held = Vec::with_capacity(entries.len());
    for (name, print) in entries {
        let file = files.get(name.as_str()).copied();
        let language = Language::from_path(name);
        let grammar = grammar(family, name);
        let within = language.is_some() && file.is_none_or(File::keeps) && room > 0;
        room -= usize::from(within);
        let manifest = file.is_some() && manifests.accepts(name);
        let (manifest, skipped) = match (stale.contains(name.as_str()), file) {
            (false, _) => (manifest, None),
            (true, None) => continue,
            (true, Some(file)) => match file.decision() {
                Decision::List(reason) => (false, Some(format!("skip_{reason}"))),
                _ if !file.keeps() || (grammar.is_some() && !within) => {
                    (false, Some(String::new()))
                }
                _ => {
                    if manifest && !capped {
                        bytes = bytes.saturating_add(file.size);
                        if cap > 0 && bytes > cap {
                            capped = true;
                            engine.on(Event::Killed(&Stop::cut("manifests", name, bytes, cap)));
                        }
                    }
                    let member = manifest && (grammar.is_some() || !capped);
                    match grammar.is_some() || member {
                        true => (member, None),
                        false => (false, Some(String::new())),
                    }
                }
            },
        };
        held.push(Held {
            name,
            grammar,
            print: *print,
            bytes: file.map_or(0, |f| f.size),
            manifest,
            skipped,
        });
    }
    Ok(held)
}
