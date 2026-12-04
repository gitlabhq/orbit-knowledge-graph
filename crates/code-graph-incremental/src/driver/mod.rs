mod repository;

pub use repository::{Options, WORKER_STACK_BYTES, repository};
pub use tree_vm::Report;

use orbit_utils::vfs::{Decision, File, Vfs};
use tree_vm::ext::{Content, Input};
use tree_vm::{Engine, Fingerprint, Meter, Session};

use crate::error::Error;

/// The files a route claims, up to `max_files`.
pub fn candidates<'a>(
    repository: &'a Vfs<()>,
    routing: &'a tree_vm::Routing,
    max_files: usize,
) -> impl Iterator<Item = &'a File<'static, ()>> {
    repository
        .files()
        .filter(|file| file.keeps() && routing.route(&file.path).is_some())
        .take(if max_files == 0 {
            usize::MAX
        } else {
            max_files
        })
}

/// TSV observer writing to `dir`, sampling memory and flushing every `CGI_OBSERVE_SAMPLE_MS`.
#[cfg(feature = "profile")]
pub fn observe(dir: &std::path::Path) -> std::io::Result<std::sync::Arc<dyn tree_vm::Observer>> {
    let every = std::env::var("CGI_OBSERVE_SAMPLE_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    Ok(tree_vm::Tsv::new(
        dir,
        std::time::Duration::from_millis(every),
    )?)
}

/// Every input the session holds: those with a tree and those that failed.
pub fn names(session: &Session) -> impl Iterator<Item = &str> {
    (session.tree_names()).chain(session.failures().iter().map(|f| f.name.as_str()))
}

/// A print of a file's bytes, for clients with no cheaper print of their own.
pub fn content_print(repository: &Vfs<()>, path: &str) -> Fingerprint {
    Fingerprint::of(&repository.read(path).unwrap_or_default())
}

/// Runs the engine over `repository`, reading only the files whose `print` `session` has not seen;
/// a changed file the repository policy rejects is skipped with its reason.
pub fn index(
    engine: &Engine,
    session: Session,
    repository: &Vfs<()>,
    print: &dyn Fn(&Vfs<()>, &str) -> Fingerprint,
    run: &Meter,
) -> Result<(Session, Report), Error> {
    let held: Vec<(&File<'static, ()>, Fingerprint, Option<String>)> = (repository.files())
        .map(|file| {
            let print = print(repository, &file.path);
            let skipped = match file.decision() {
                _ if !session.stale(&file.path, print) => None,
                Decision::List(reason) => Some(format!("skip_{reason}")),
                _ if !file.keeps() => Some(String::new()),
                _ => None,
            };
            (file, print, skipped)
        })
        .collect();
    let inputs: Vec<Input<'_>> = (held.iter())
        .map(|(file, print, skipped)| Input {
            name: &file.path,
            grammar: None,
            print: *print,
            bytes: file.size,
            content: match skipped {
                Some(reason) => Content::Skipped(reason),
                None => Content::Unread,
            },
        })
        .collect();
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
