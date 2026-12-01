mod repository;
mod state;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use rayon::prelude::*;

pub use repository::{Options, WORKER_STACK_BYTES, repository};
pub use state::{SNAPSHOT_VERSION, SourceFile, Staged, State};

use crate::engine::observe::Event;
use crate::engine::{self, Engine, Phase, Row};
use crate::error::Error;
use crate::language::SupportLang;
use crate::sentinel::{Killed, Sentinel};
use crate::tree::{Building, Edge, Set, Tree};

#[derive(Default)]
pub struct Report {
    pub skipped: Vec<Killed>,
    pub limited: Vec<Killed>,
    pub unread_files: Vec<String>,
    pub files: HashMap<String, FileStats>,
    pub rows: Vec<Row>,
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

/// Indexes the family's files of `repository` into a fresh graph.
pub fn index(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    run: &Sentinel,
) -> Result<(State, Report), Error> {
    let mut report = Report::default();
    let mut outcomes = Outcomes::default();
    let (files, configs) = sources(engine, repository, &mut report, &mut outcomes);
    let mut state = State {
        configs,
        ..State::default()
    };
    insert(engine, &mut state, &files, run, &mut report, &mut outcomes)?;
    unparsed(engine, repository, &mut state, &outcomes);
    finish(engine, &mut state, run, &mut report)?;
    Ok((state, report))
}

/// Re-indexes the changed files of `repository` into `state`, dropping the
/// files in `removed`.
pub fn reindex(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    mut state: State,
    removed: &[String],
    run: &Sentinel,
) -> Result<(State, Report), Error> {
    let mut report = Report::default();
    let mut outcomes = Outcomes::default();
    let (files, configs) = sources(engine, repository, &mut report, &mut outcomes);
    let gone: std::collections::HashSet<&str> = removed
        .iter()
        .map(String::as_str)
        .chain(report.unread_files.iter().map(String::as_str))
        .chain(files.iter().map(|f| f.path.as_str()))
        .chain(configs.iter().map(|f| f.path.as_str()))
        .collect();
    state.retain(|label| !gone.contains(label));
    state.configs.extend(configs);
    insert(engine, &mut state, &files, run, &mut report, &mut outcomes)?;
    unparsed(engine, repository, &mut state, &outcomes);
    finish(engine, &mut state, run, &mut report)?;
    Ok((state, report))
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
    state: &mut State,
    files: &[SourceFile],
    run: &Sentinel,
    report: &mut Report,
    outcomes: &mut Outcomes,
) -> Result<(), Error> {
    let (own, _) = engine.pipeline.split();
    let done: Vec<_> = files
        .par_iter()
        .map(|file| (file, Instant::now(), one_file(engine, file, own, run)))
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
            Ok((trees, edges, cut)) => {
                outcomes.record(&file.path, FileOutcome::Parsed);
                report.limited.extend(cut);
                state.session.push(trees, edges);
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
/// limit that cut its parse, if one did.
type Parsed = (Vec<Tree>, Vec<Edge>, Option<Killed>);

fn one_file(
    engine: &Engine,
    file: &SourceFile,
    phases: &[Phase],
    run: &Sentinel,
) -> Result<Parsed, Killed> {
    engine.on(Event::PhaseStart);
    engine.on(Event::FileStart);
    let (tree, cut) = crate::frontend::parse(engine, &file.path, &file.content, run)?;
    engine.on(Event::PhaseEnd("parse"));
    engine.on(Event::FileEnd {
        phase: "parse",
        label: &tree.label,
        nodes: tree.node_count(),
    });
    let input = engine.lang.input_set();
    let mut sets: Vec<Set> = engine
        .lang
        .tree_sets()
        .iter()
        .map(|_| Set::Frozen(Vec::new()))
        .collect();
    sets[input] = Set::Building(vec![tree]);
    let mut edges = Vec::new();
    let (builds, rest) = phases.split_at(frozen(phases));
    let mut walk = |phases: &[Phase], sets: &mut [Set]| {
        for phase in phases {
            let ran = engine::run_phase(phase, sets, &[], engine, run)?;
            if let Some(killed) = ran.stopped {
                return Err(killed);
            }
            edges.extend(ran.out.edges);
        }
        Ok(())
    };
    walk(builds, &mut sets)?;
    let Set::Building(file) = std::mem::replace(&mut sets[input], Set::Frozen(Vec::new())) else {
        unreachable!("a file's trees build until they freeze")
    };
    let mut file = crate::tree::freeze_group(file, &engine.lang);
    tag_language(&mut file, &engine.lang);
    sets[input] = Set::Frozen(file);
    walk(rest, &mut sets)?;
    Ok((sets.swap_remove(input).into_frozen(), edges, cut))
}

/// Where `phases` stop building trees: the trees freeze before that phase.
fn frozen(phases: &[Phase]) -> usize {
    phases
        .iter()
        .position(|p| !p.builds())
        .unwrap_or(phases.len())
}

pub fn finish(
    engine: &Engine,
    state: &mut State,
    run: &Sentinel,
    report: &mut Report,
) -> Result<(), Error> {
    let (_, rest) = engine.pipeline.split();
    let input = engine.lang.input_set();
    state.session.linked_from = state.session.edges.len();
    let paths: Vec<&str> = state
        .session
        .trees
        .iter()
        .map(|tree| tree.label.as_str())
        .chain(state.configs.iter().map(|file| file.path.as_str()))
        .collect();
    let built: Vec<Option<Tree<Building>>> = engine
        .sets
        .iter()
        .map(|frontend| {
            Some(
                frontend
                    .as_ref()?
                    .build(&paths, &state.configs, &engine.lang),
            )
        })
        .collect();
    let mut sets: Vec<Set> = built
        .into_iter()
        .enumerate()
        .map(|(set, tree)| match set == input {
            true => Set::Frozen(std::mem::take(&mut state.session.trees)),
            false => Set::Building(tree.into_iter().collect()),
        })
        .collect();
    let (builds, after) = rest.split_at(frozen(rest));
    let mut walk = |phases: &[Phase], sets: &mut [Set]| -> Result<(), Error> {
        for phase in phases {
            let ran = engine::run_phase(phase, sets, &state.session.edges, engine, run)?;
            report.skipped.extend(ran.stopped);
            report.rows.extend(ran.out.rows);
            state.session.edges.extend(ran.out.edges);
        }
        Ok(())
    };
    walk(builds, &mut sets)?;
    let mut sets: Vec<Set> = sets
        .into_iter()
        .map(|set| Set::Frozen(set.into_frozen()))
        .collect();
    walk(after, &mut sets)?;
    let mut sets: Vec<Vec<Tree>> = sets.into_iter().map(Set::into_frozen).collect();
    state.session.trees = std::mem::take(&mut sets[input]);
    state.sets = sets;
    Ok(())
}

/// The family's source files and manifests, read; unreadable ones are reported.
fn sources(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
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
    for file in candidates(repository, engine.limits.max_files) {
        if !engine.reads(&file.path) {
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
    let cap = engine.limits.max_manifest_bytes;
    let mut bytes = 0u64;
    let mut configs = Vec::new();
    for file in repository.files().filter(|file| file.keeps()) {
        if !engine.set_reads(&file.path) {
            continue;
        }
        bytes = bytes.saturating_add(file.size);
        if cap > 0 && bytes > cap {
            report.limited.push(Killed::limit(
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
    state: &mut State,
    outcomes: &Outcomes,
) {
    for file in repository.files() {
        let path = file.path.as_ref();
        let reason = match outcomes.0.get(path) {
            Some(FileOutcome::Parsed) => continue,
            Some(outcome) => outcome.reason(),
            None => String::new(),
        };
        let mut tree = [crate::driver::stub(&engine.lang, path, file.size, &reason)];
        tag_language(&mut tree, &engine.lang);
        state.session.trees.extend(tree);
    }
}

/// Tags the root with its path's language, after the build phases that may replace the root.
fn tag_language(group: &mut [Tree], lang: &crate::intern::Lang) {
    if let Some(language) = SupportLang::from_path(&group[0].label) {
        let language: &str = language.into();
        let (key, val) = (lang.syms.intern("language"), lang.syms.intern(language));
        let root = group[0].root().index();
        crate::tree::tag(group, 0, root, key, val);
    }
}

/// The tree of a file the engine did not parse: a bare `__source_file` root
/// named by its path, tagged with the reason when there is one.
pub(crate) fn stub(lang: &crate::intern::Lang, path: &str, size: u64, reason: &str) -> Tree {
    let mut tree = Tree::new(crate::tree::Node {
        kind: lang.intern_kind("__source_file"),
        named: true,
        sym: lang.syms.intern(path),
        end: size as u32,
        ..Default::default()
    });
    tree.label = path.to_string();
    if !reason.is_empty() {
        tree.set_tag(0, lang.syms.intern("reason"), lang.syms.intern(reason));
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
