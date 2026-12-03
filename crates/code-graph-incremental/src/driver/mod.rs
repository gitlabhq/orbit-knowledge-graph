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

pub fn index(
    engine: &Engine,
    family: &str,
    repository: &Vfs<()>,
    run: &Meter,
) -> Result<(Session, Report), Error> {
    reindex(engine, family, repository, Session::default(), run)
}

pub fn reindex(
    engine: &Engine,
    family: &str,
    repository: &Vfs<()>,
    session: Session,
    run: &Meter,
) -> Result<(Session, Report), Error> {
    let entries = fingerprints(repository);
    reindex_with(engine, family, session, &entries, |_| Ok(repository), run)
}

pub fn fingerprints(repository: &Vfs<()>) -> Vec<(String, Fingerprint)> {
    repository
        .files()
        .map(|file| {
            let bytes = repository.read(&file.path).unwrap_or_default();
            (file.path.to_string(), Fingerprint::of(&bytes))
        })
        .collect()
}

/// Runs `family`'s engine over `entries`, reading only the stale ones from what `open` returns.
pub fn reindex_with<R, E>(
    engine: &Engine,
    family: &str,
    session: Session,
    entries: &[(String, Fingerprint)],
    open: impl FnOnce(&[String]) -> Result<R, E>,
    run: &Meter,
) -> Result<(Session, Report), E>
where
    R: std::ops::Deref<Target = Vfs<()>>,
    E: From<Error>,
{
    let stale: Vec<String> = (entries.iter())
        .filter(|(name, print)| session.stale(name, *print))
        .map(|(name, _)| name.clone())
        .collect();
    let repository = open(&stale)?;
    let held = intake(engine, family, &repository, entries, &stale).map_err(E::from)?;
    let inputs: Vec<Input<'_>> = held.iter().map(Held::input).collect();
    let fresh = session.is_empty();
    engine.run(session, &inputs, run).map_err(|killed| {
        E::from(match fresh {
            true => Error::Killed(killed),
            false => Error::Reindex {
                cause: Box::new(Error::Killed(killed)),
            },
        })
    })
}

struct Held<'a> {
    name: &'a str,
    grammar: Option<&'static str>,
    print: Fingerprint,
    bytes: u64,
    content: Owned,
}

enum Owned {
    Text(String),
    Kept,
    Unread,
    Skipped(String),
}

impl Held<'_> {
    fn input(&self) -> Input<'_> {
        Input {
            name: self.name,
            grammar: self.grammar,
            sets: PROJECT,
            print: self.print,
            bytes: self.bytes,
            content: match &self.content {
                Owned::Text(text) => Content::Text(text),
                Owned::Kept => Content::Kept,
                Owned::Unread => Content::Unread,
                Owned::Skipped(reason) => Content::Skipped(reason),
            },
        }
    }
}

/// Picks each entry's grammar and content: unchanged entries stay kept, the first
/// `max_inputs` code files parse, and manifests read until their bytes pass the cap.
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
        let content = match (stale.contains(name.as_str()), file) {
            (false, _) => Owned::Kept,
            (true, None) => continue,
            (true, Some(file)) => match file.decision() {
                Decision::List(reason) => Owned::Skipped(format!("skip_{reason}")),
                _ if !file.keeps() || (grammar.is_some() && !within) => {
                    Owned::Skipped(String::new())
                }
                _ => {
                    let manifest = manifests.accepts(name);
                    if manifest && !capped {
                        bytes = bytes.saturating_add(file.size);
                        if cap > 0 && bytes > cap {
                            capped = true;
                            engine.on(Event::Killed(&Stop::cut("manifests", name, bytes, cap)));
                        }
                    }
                    match grammar.is_some() || (manifest && !capped) {
                        true => read(repository, name),
                        false => Owned::Skipped(String::new()),
                    }
                }
            },
        };
        held.push(Held {
            name,
            grammar,
            print: *print,
            bytes: file.map_or(0, |f| f.size),
            content,
        });
    }
    Ok(held)
}

fn read(repository: &Vfs<()>, name: &str) -> Owned {
    let text =
        (repository.read(name).ok()).and_then(|bytes| String::from_utf8(bytes.to_vec()).ok());
    text.map_or(Owned::Unread, Owned::Text)
}
