mod repository;
mod state;

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use rayon::prelude::*;

pub use repository::{Options, WORKER_STACK_BYTES, repository};
pub use state::{SNAPSHOT_VERSION, SourceFile, State};

use crate::error::Error;
use crate::language::SupportLang;
use rule_engine::Input;
use rule_engine::sentinel::{Cut, Killed, Sentinel};
use rule_engine::session::{Fingerprint, Grouped, Reindexing, Session, fingerprint};
use rule_engine::tree::{Edge, Tree};
use rule_engine::{Engine, Row};

#[derive(Default)]
pub struct Report {
    pub skipped: Vec<Killed>,
    pub limited: Vec<Cut>,
    pub unread_files: Vec<String>,
    pub files: HashMap<String, FileStats>,
    pub rows: Vec<Row>,
    pub counters: rule_engine::Counters,
}

pub struct FileStats {
    pub language: SupportLang,
    pub bytes: u64,
    pub parse: Duration,
}

/// The files a repository offers for indexing, in its order, up to `max_files`.
pub fn candidates(
    repository: &orbit_utils::vfs::Vfs<()>,
    max_files: usize,
) -> impl Iterator<Item = &orbit_utils::vfs::File<'static, ()>> {
    repository
        .files()
        .filter(|file| file.keeps() && SupportLang::from_path(&file.path).is_some())
        .take(if max_files == 0 {
            usize::MAX
        } else {
            max_files
        })
}

/// Indexes the files of `repository` into a fresh graph.
pub fn index(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    run: &Sentinel,
) -> Result<(State, Report), Error> {
    reindex(engine, repository, State::default(), run)
}

/// Reindexes `state` against `repository`, every file there is now, each
/// fingerprinted by its content: changed files are read again and files
/// gone from it leave the graph.
pub fn reindex(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    state: State,
    run: &Sentinel,
) -> Result<(State, Report), Error> {
    state
        .reindex(&fingerprints(repository))
        .run(engine, repository, run)
}

/// Every file of `repository` with the fingerprint of its content.
pub fn fingerprints(repository: &orbit_utils::vfs::Vfs<()>) -> Vec<(String, Fingerprint)> {
    repository
        .files()
        .map(|file| {
            let bytes = repository.read(&file.path).unwrap_or_default();
            (file.path.to_string(), fingerprint(&bytes))
        })
        .collect()
}

impl State {
    /// Starts a reindex over `entries`, every file there is now with its
    /// fingerprint; [`Reindex::changed`] names the files to read.
    pub fn reindex(mut self, entries: &[(String, Fingerprint)]) -> Reindex {
        let entries: Vec<(&str, Fingerprint)> = entries
            .iter()
            .map(|(path, print)| (path.as_str(), *print))
            .collect();
        let fresh = self.session.trees.is_empty();
        let session = std::mem::take(&mut self.session).diff(&entries);
        Reindex {
            state: self,
            session,
            fresh,
        }
    }
}

/// A reindex between its diff and its run.
pub struct Reindex {
    state: State,
    session: Session<Reindexing>,
    fresh: bool,
}

impl Reindex {
    /// The files that are new or changed, to read for [`Reindex::run`].
    pub fn changed(&self) -> &[String] {
        self.session.changed()
    }

    /// The files the graph held that are gone.
    pub fn removed(&self) -> &[String] {
        self.session.removed()
    }

    /// Indexes the changed files, read from `repository`, into the graph.
    pub fn run(
        self,
        engine: &Engine,
        repository: &orbit_utils::vfs::Vfs<()>,
        run: &Sentinel,
    ) -> Result<(State, Report), Error> {
        let fresh = self.fresh;
        self.apply(engine, repository, run)
            .map_err(|cause| match fresh {
                true => cause,
                false => Error::Reindex {
                    cause: Box::new(cause),
                },
            })
    }

    fn apply(
        self,
        engine: &Engine,
        repository: &orbit_utils::vfs::Vfs<()>,
        run: &Sentinel,
    ) -> Result<(State, Report), Error> {
        let Reindex {
            mut state,
            mut session,
            ..
        } = self;
        let mut report = Report::default();
        let mut outcomes = Outcomes::default();
        let gone: HashSet<&str> = session
            .changed()
            .iter()
            .chain(session.removed())
            .map(String::as_str)
            .collect();
        let changed: HashSet<&str> = session.changed().iter().map(String::as_str).collect();
        let (files, configs) = sources(engine, repository, &changed, &mut report, &mut outcomes);
        state.configs.retain(|c| !gone.contains(c.path.as_str()));
        drop((gone, changed));
        state.configs.extend(configs);
        insert(
            engine,
            &mut session,
            &files,
            run,
            &mut report,
            &mut outcomes,
        )?;
        unparsed(engine, repository, &mut session, &outcomes);
        let (session, sets) = finish(engine, session, &state.configs, run, &mut report)?;
        state.sets = sets;
        state.session = session.indexed();
        Ok((state, report))
    }
}

/// How the driver settled one repository file, ranked so a later, stronger
/// outcome replaces a weaker one.
#[derive(Clone, Copy)]
enum FileOutcome {
    Unread,
    Killed(&'static str),
    Listed(&'static str),
    Parsed,
}

impl FileOutcome {
    fn rank(self) -> u8 {
        match self {
            Self::Unread => 0,
            Self::Killed(_) => 1,
            Self::Listed(_) => 2,
            Self::Parsed => 3,
        }
    }

    fn reason(self) -> String {
        match self {
            Self::Unread => "fault_file_read".into(),
            Self::Killed(word) => word.into(),
            Self::Listed(reason) => format!("skip_{reason}"),
            Self::Parsed => String::new(),
        }
    }
}

#[derive(Default)]
struct Outcomes(HashMap<String, FileOutcome>);

impl Outcomes {
    fn listed(repository: &orbit_utils::vfs::Vfs<()>) -> Self {
        let mut outcomes = Self::default();
        outcomes.list(repository);
        outcomes
    }

    fn list(&mut self, repository: &orbit_utils::vfs::Vfs<()>) {
        for file in repository.files() {
            if let orbit_utils::vfs::Decision::List(reason) = file.decision() {
                self.record(&file.path, FileOutcome::Listed(reason));
            }
        }
    }

    fn record(&mut self, path: &str, outcome: FileOutcome) {
        match self.0.get_mut(path) {
            Some(held) if held.rank() > outcome.rank() => {}
            Some(held) => *held = outcome,
            None => {
                self.0.insert(path.to_string(), outcome);
            }
        }
    }
}

fn insert(
    engine: &Engine,
    session: &mut Session<Reindexing>,
    files: &[SourceFile],
    run: &Sentinel,
    report: &mut Report,
    outcomes: &mut Outcomes,
) -> Result<(), Error> {
    let done: Vec<_> = files
        .par_iter()
        .map(|file| (file, Instant::now(), one_file(engine, file, run)))
        .map(|(file, started, result)| (file, started.elapsed(), result))
        .collect();
    run.check()?;
    for (file, elapsed, result) in done {
        let language =
            SupportLang::from_path(&file.path).expect("a file the engine reads has a language");
        report.files.insert(
            file.path.clone(),
            FileStats {
                language,
                bytes: file.content.len() as u64,
                parse: elapsed,
            },
        );
        match result {
            Ok((trees, edges, cut, counters)) => {
                report.counters.add(&counters);
                outcomes.record(&file.path, FileOutcome::Parsed);
                report.limited.extend(cut);
                session.push(&file.path, trees, edges);
            }
            Err(killed) => {
                outcomes.record(&killed.path, FileOutcome::Killed(skip_word(&killed.label)));
                report.skipped.push(killed);
            }
        }
    }
    Ok(())
}

/// A file's trees, its own and those mounted in it, their edges, and the
/// limits that cut its parse and its phases.
type Parsed = (Vec<Tree>, Vec<Edge>, Vec<Cut>, rule_engine::Counters);

fn one_file(engine: &Engine, file: &SourceFile, run: &Sentinel) -> Result<Parsed, Killed> {
    let (tree, cut) = crate::frontend::parse(engine, &file.path, &file.content, run)?;
    let ran = engine.run_tree(tree, run)?;
    Ok((
        ran.trees,
        ran.edges,
        cut.into_iter().chain(ran.cuts).collect(),
        ran.counters,
    ))
}

/// Runs the phases after the per-file ones over `session` and the whole
/// tree sets built from it and `configs`; the whole sets' trees.
pub fn finish(
    engine: &Engine,
    session: Session<Reindexing>,
    configs: &[SourceFile],
    run: &Sentinel,
    report: &mut Report,
) -> Result<(Session<Grouped>, Vec<Vec<Tree>>), Error> {
    let inputs: Vec<Input> = configs
        .iter()
        .map(|file| Input {
            label: &file.path,
            text: Some(&file.content),
        })
        .collect();
    let (session, done) = engine.run_group(session, &inputs, run)?;
    report.limited.extend(done.cuts);
    report.skipped.extend(done.skipped);
    report.rows.extend(done.rows);
    report.counters.add(&done.counters);
    Ok((session, done.sets))
}

/// The family's source files and manifests, read; unreadable ones are reported.
fn sources(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    changed: &HashSet<&str>,
    report: &mut Report,
    outcomes: &mut Outcomes,
) -> (Vec<SourceFile>, Vec<SourceFile>) {
    let read = |path: &str| {
        repository
            .read(path)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes.to_vec()).ok())
    };
    let mut files = Vec::new();
    for file in candidates(repository, engine.config.max_inputs) {
        if !changed.contains(file.path.as_ref()) || !engine.reads(&file.path) {
            continue;
        }
        match read(&file.path) {
            Some(content) => files.push(SourceFile {
                path: file.path.to_string(),
                content,
            }),
            None => {
                outcomes.record(&file.path, FileOutcome::Unread);
                report.unread_files.push(file.path.to_string());
            }
        }
    }
    let cap = engine.config.max_set_input_bytes;
    let mut bytes = 0u64;
    let mut configs = Vec::new();
    for file in repository.files().filter(|file| file.keeps()) {
        if !changed.contains(file.path.as_ref()) || !engine.set_reads(&file.path) {
            continue;
        }
        bytes = bytes.saturating_add(file.size);
        if cap > 0 && bytes > cap {
            report.limited.push(Cut::new(
                "manifests",
                &file.path,
                bytes as usize,
                cap as usize,
            ));
            break;
        }
        match read(&file.path) {
            Some(content) => configs.push(SourceFile {
                path: file.path.to_string(),
                content,
            }),
            None => {
                outcomes.record(&file.path, FileOutcome::Unread);
                report.unread_files.push(file.path.to_string());
            }
        }
    }
    outcomes.list(repository);
    (files, configs)
}

/// A `File` row for every repository file that has no tree, with the reason.
fn unparsed(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    session: &mut Session<Reindexing>,
    outcomes: &Outcomes,
) {
    let changed: HashSet<String> = session.changed().iter().cloned().collect();
    for file in repository
        .files()
        .filter(|file| changed.contains(file.path.as_ref()))
    {
        let path = file.path.as_ref();
        let reason = match outcomes.0.get(path) {
            Some(FileOutcome::Parsed) => continue,
            Some(outcome) => outcome.reason(),
            None => String::new(),
        };
        let mut tree = [crate::driver::stub(
            &engine.symbols,
            path,
            file.size,
            &reason,
        )];
        tag_language(&mut tree, &engine.symbols);
        session.push(path, tree.into(), Vec::new());
    }
}

/// Tags the root with its path's language, after the build phases that may replace the root.
pub(crate) fn tag_language(group: &mut [Tree], lang: &rule_engine::intern::Symbols) {
    if let Some(language) = SupportLang::from_path(&group[0].label) {
        let language: &str = language.into();
        let (key, val) = (lang.syms.intern("language"), lang.syms.intern(language));
        let root = group[0].root().index();
        rule_engine::tree::tag(&mut group[0], root, key, val);
    }
}

/// The tree of a file the engine did not parse: a bare `__source_file` root
/// named by its path, tagged with the reason when there is one.
pub(crate) fn stub(
    lang: &rule_engine::intern::Symbols,
    path: &str,
    size: u64,
    reason: &str,
) -> Tree {
    let mut tree = Tree::new(rule_engine::tree::Node {
        kind: lang.intern_kind("__source_file"),
        named: true,
        sym: lang.syms.intern(path),
        end: size as u32,
        ..Default::default()
    });
    tree.label = path.to_string();
    if !reason.is_empty() {
        tree.set_tag(
            rule_engine::Id::new(0),
            lang.syms.intern("reason"),
            lang.syms.intern(reason),
        );
    }
    tree.freeze()
}

/// The `File` row's reason for a file a budget or cap stopped, by the stop's label.
fn skip_word(label: &str) -> &'static str {
    match label {
        "parse" => "skip_timeout_parse",
        "stack" => "skip_stack_limit",
        "edges" => "skip_too_many_edges",
        "rewrite" => "skip_timeout_walk",
        "link" => "skip_timeout_ssa",
        _ => "skip_timeout_sentinel",
    }
}
