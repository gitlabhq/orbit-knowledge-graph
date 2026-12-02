mod repository;
mod state;

pub use repository::{Options, WORKER_STACK_BYTES, repository};
pub use state::open;
pub use tree_vm::Report;

use crate::error::Error;
use crate::language::Language;
use tree_vm::Engine;
use tree_vm::ext::{About, Source};
use tree_vm::{Fingerprint, Meter, Session};

pub fn candidates(
    repository: &orbit_utils::vfs::Vfs<()>,
    max_files: usize,
) -> impl Iterator<Item = &orbit_utils::vfs::File<'static, ()>> {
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

pub fn index(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    run: &Meter,
) -> Result<(Session, Report), Error> {
    reindex(engine, repository, Session::default(), run)
}

pub fn reindex(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    session: Session,
    run: &Meter,
) -> Result<(Session, Report), Error> {
    let entries = fingerprints(repository);
    reindex_with(
        engine,
        session,
        &entries,
        |_| Ok(Files::new(repository)),
        run,
    )
}

pub fn fingerprints(repository: &orbit_utils::vfs::Vfs<()>) -> Vec<(String, Fingerprint)> {
    repository
        .files()
        .map(|file| {
            let bytes = repository.read(&file.path).unwrap_or_default();
            (file.path.to_string(), Fingerprint::of(&bytes))
        })
        .collect()
}

pub fn reindex_with<R, E>(
    engine: &Engine,
    session: Session,
    entries: &[(String, Fingerprint)],
    open: impl FnOnce(&[String]) -> Result<Files<R>, E>,
    run: &Meter,
) -> Result<(Session, Report), E>
where
    R: std::ops::Deref<Target = orbit_utils::vfs::Vfs<()>> + Sync,
    E: From<Error>,
{
    let entries: Vec<(&str, Fingerprint)> = entries
        .iter()
        .map(|(path, print)| (path.as_str(), *print))
        .collect();
    let fresh = session.is_empty();
    let ran = engine.index(
        session,
        &entries,
        |changed| open(changed).map_err(Indexing::Open),
        run,
    );
    match ran {
        Ok(done) => Ok(done),
        Err(Indexing::Open(error)) => Err(error),
        Err(Indexing::Killed(killed)) => Err(E::from(match fresh {
            true => Error::Killed(killed),
            false => Error::Reindex {
                cause: Box::new(Error::Killed(killed)),
            },
        })),
    }
}

enum Indexing<E> {
    Open(E),
    Killed(tree_vm::ext::Stop),
}

impl<E> From<tree_vm::ext::Stop> for Indexing<E> {
    fn from(killed: tree_vm::ext::Stop) -> Self {
        Self::Killed(killed)
    }
}

pub struct Files<R> {
    repository: R,
    about: rustc_hash::FxHashMap<String, (u64, Option<String>)>,
}

impl<R: std::ops::Deref<Target = orbit_utils::vfs::Vfs<()>>> Files<R> {
    pub fn new(repository: R) -> Self {
        let about = repository
            .files()
            .map(|file| {
                let skip = match file.decision() {
                    orbit_utils::vfs::Decision::List(reason) => Some(format!("skip_{reason}")),
                    _ if !file.keeps() => Some(String::new()),
                    _ => None,
                };
                (file.path.to_string(), (file.size, skip))
            })
            .collect();
        Self { repository, about }
    }
}

impl<R: std::ops::Deref<Target = orbit_utils::vfs::Vfs<()>> + Sync> Source for Files<R> {
    fn about(&self, label: &str) -> Option<About> {
        let (bytes, skip) = self.about.get(label)?;
        Some(About {
            bytes: *bytes,
            skip: skip.clone(),
        })
    }

    fn read(&self, label: &str) -> Option<String> {
        self.repository
            .read(label)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes.to_vec()).ok())
    }
}
