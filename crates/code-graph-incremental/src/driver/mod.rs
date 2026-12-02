mod repository;
mod state;

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use rayon::prelude::*;

pub use repository::{Options, WORKER_STACK_BYTES, repository};
pub use state::{SNAPSHOT_VERSION, SourceFile, State};

use crate::error::Error;
use crate::language::SupportLang;
use tree_vm::Input;
use tree_vm::sentinel::{Cut, Killed, Limits};
use tree_vm::session::{Fingerprint, Grouped, Session, fingerprint};
use tree_vm::tree::Tree;
use tree_vm::{Engine, Inputs, Row, Step};

#[derive(Default)]
pub struct Report {
    pub skipped: Vec<Killed>,
    pub limited: Vec<Cut>,
    pub unread_files: Vec<String>,
    pub files: HashMap<String, FileStats>,
    pub rows: Vec<Row>,
    pub counters: tree_vm::Counters,
}

pub struct FileStats {
    pub language: SupportLang,
    pub bytes: u64,
    pub parse: Duration,
}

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

pub fn index(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    run: &Limits,
) -> Result<(State, Report), Error> {
    reindex(engine, repository, State::default(), run)
}

pub fn reindex(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    state: State,
    run: &Limits,
) -> Result<(State, Report), Error> {
    state
        .reindex(engine, &fingerprints(repository))
        .run(engine, repository, run)
}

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
    pub fn reindex<'e>(
        mut self,
        engine: &'e Engine,
        entries: &[(String, Fingerprint)],
    ) -> Reindex<'e> {
        let entries: Vec<(&str, Fingerprint)> = entries
            .iter()
            .map(|(path, print)| (path.as_str(), *print))
            .collect();
        let fresh = self.session.trees.is_empty();
        let reindex = engine.reindex(std::mem::take(&mut self.session), &entries);
        Reindex {
            state: self,
            reindex,
            fresh,
        }
    }
}

pub struct Reindex<'e> {
    state: State,
    reindex: tree_vm::Reindex<'e>,
    fresh: bool,
}

impl Reindex<'_> {
    pub fn changed(&self) -> &[String] {
        self.reindex.changed()
    }

    pub fn removed(&self) -> &[String] {
        self.reindex.removed()
    }

    pub fn run(
        self,
        engine: &Engine,
        repository: &orbit_utils::vfs::Vfs<()>,
        run: &Limits,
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
        run: &Limits,
    ) -> Result<(State, Report), Error> {
        let Reindex {
            mut state, reindex, ..
        } = self;
        let mut report = Report::default();
        let mut outcomes = Outcomes::default();
        let gone: HashSet<&str> = reindex
            .changed()
            .iter()
            .chain(reindex.removed())
            .map(String::as_str)
            .collect();
        let changed: HashSet<&str> = reindex.changed().iter().map(String::as_str).collect();
        let (files, configs) = sources(engine, repository, &changed, &mut report, &mut outcomes);
        state.configs.retain(|c| !gone.contains(c.path.as_str()));
        drop((gone, changed));
        state.configs.extend(configs);
        let changed: HashSet<String> = reindex.changed().iter().cloned().collect();
        insert(engine, &reindex, &files, run, &mut report, &mut outcomes)?;
        let mut step = reindex.inputs_done();
        unparsed(engine, repository, &mut step, &changed, &outcomes);
        let (session, sets) = finish(engine, step, &state.configs, run, &mut report)?;
        state.sets = sets;
        state.session = session.indexed();
        Ok((state, report))
    }
}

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
    reindex: &tree_vm::Reindex<'_>,
    files: &[SourceFile],
    run: &Limits,
    report: &mut Report,
    outcomes: &mut Outcomes,
) -> Result<(), Error> {
    let done: Vec<_> = files
        .par_iter()
        .enumerate()
        .map(|(index, file)| {
            let started = Instant::now();
            let parse = run.input(
                &engine.config,
                crate::frontend::PARSE,
                &file.path,
                "file_parse_ms",
            );
            let input = Input {
                label: &file.path,
                text: Some(&file.content),
            };
            let result = reindex.input(index, input, &parse, run);
            (file, started.elapsed(), result)
        })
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
            Ok(()) => outcomes.record(&file.path, FileOutcome::Parsed),
            Err(killed) => {
                outcomes.record(&killed.path, FileOutcome::Killed(skip_word(&killed.label)))
            }
        }
    }
    Ok(())
}

pub fn finish(
    engine: &Engine,
    step: Step<Inputs>,
    configs: &[SourceFile],
    run: &Limits,
    report: &mut Report,
) -> Result<(Session<Grouped>, Vec<Vec<Tree>>), Error> {
    let inputs: Vec<Input> = configs
        .iter()
        .map(|file| Input {
            label: &file.path,
            text: Some(&file.content),
        })
        .collect();
    let (session, done) = step.run(engine, &inputs, run)?;
    report.limited.extend(done.cuts);
    report.skipped.extend(done.kills);
    report.rows.extend(done.rows);
    report.counters.add(&done.counters);
    Ok((session, done.sets))
}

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

fn unparsed(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    step: &mut Step<Inputs>,
    changed: &HashSet<String>,
    outcomes: &Outcomes,
) {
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
        step.push(path, tree.into());
    }
}

pub(crate) fn tag_language(group: &mut [Tree], lang: &tree_vm::tree::Symbols) {
    if let Some(language) = SupportLang::from_path(&group[0].label) {
        let language: &str = language.into();
        let (key, val) = (lang.syms.intern("language"), lang.syms.intern(language));
        let root = group[0].root().index();
        tree_vm::tree::tag(&mut group[0], root, key, val);
    }
}

pub(crate) fn stub(lang: &tree_vm::tree::Symbols, path: &str, size: u64, reason: &str) -> Tree {
    let mut tree = Tree::new(tree_vm::tree::Node {
        kind: lang.intern_kind("__source_file"),
        named: true,
        sym: lang.syms.intern(path),
        end: size as u32,
        ..Default::default()
    });
    tree.label = path.to_string();
    if !reason.is_empty() {
        tree.set_tag(
            tree_vm::Id::new(0),
            lang.syms.intern("reason"),
            lang.syms.intern(reason),
        );
    }
    tree.freeze()
}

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
