mod repository;
mod state;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use rayon::prelude::*;

pub use repository::{Options, WORKER_STACK_BYTES, repository};
pub use state::{SNAPSHOT_VERSION, SourceFile, State};

use smallvec::SmallVec;

use crate::engine::observe::{self, observe};
use crate::engine::{self, Around, Engine, Phase, Row, TreeSets, Trees};
use crate::error::Error;
use crate::language::SupportLang;
use crate::sentinel::{Killed, Sentinel};
use crate::tree::{Edge, Tree};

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
        .filter(|file| {
            file.keeps() && SupportLang::from_path(&file.path).is_some_and(SupportLang::has_rules)
        })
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
    let (files, configs) = sources(engine, repository, &mut report);
    let mut state = State::new(engine);
    state.configs = configs;
    insert(engine, &mut state, &files, run, &mut report)?;
    unparsed(engine, repository, &mut state, &report);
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
    let (files, configs) = sources(engine, repository, &mut report);
    let gone: std::collections::HashSet<&str> = removed
        .iter()
        .map(String::as_str)
        .chain(report.unread_files.iter().map(String::as_str))
        .chain(files.iter().map(|f| f.path.as_str()))
        .chain(configs.iter().map(|f| f.path.as_str()))
        .collect();
    state.retain(|label| !gone.contains(label));
    state.configs.extend(configs);
    insert(engine, &mut state, &files, run, &mut report)?;
    unparsed(engine, repository, &mut state, &report);
    finish(engine, &mut state, run, &mut report)?;
    Ok((state, report))
}

fn insert(
    engine: &Engine,
    state: &mut State,
    files: &[SourceFile],
    run: &Sentinel,
    report: &mut Report,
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
            Ok((tree, edges, cut)) => {
                report.limited.extend(cut);
                state.push(tree, edges);
            }
            Err(killed) => report.skipped.push(killed),
        }
    }
    Ok(())
}

fn one_file(
    engine: &Engine,
    file: &SourceFile,
    phases: &[Phase],
    run: &Sentinel,
) -> Result<(Tree, Vec<Edge>, Option<Killed>), Killed> {
    let mut obs = observe::open(engine, None);
    observe!(obs, phase_start());
    observe!(obs, file_start());
    let (tree, cut) = crate::frontend::parse(engine, &file.path, &file.content, run)?;
    observe!(obs, phase_end("parse"));
    observe!(obs, file_end("parse", &tree.label, tree.len()));
    let mut edges = Vec::new();
    let mut tree = tree;
    let frozen = phases
        .iter()
        .position(|p| !p.builds())
        .unwrap_or(phases.len());
    for (at, phase) in phases.iter().enumerate() {
        if at == frozen {
            canonical(engine, &mut tree);
        }
        observe!(obs, phase_start());
        observe!(obs, file_start());
        let around = Around::alone(engine.lang.input_set());
        edges.extend(engine::run_tree(phase, &mut tree, around, None, engine, run)?.edges);
        observe!(obs, phase_end(&phase.name));
        observe!(obs, file_end(&phase.name, &tree.label, tree.len()));
    }
    if frozen == phases.len() {
        canonical(engine, &mut tree);
    }
    Ok((tree, edges, cut))
}

/// Keeps only canonical nodes with their text frozen into symbols, and drops
/// the source.
fn canonical(engine: &Engine, tree: &mut Tree) {
    let root = tree.root;
    tree.node_mut(root).kind = engine.lang.tree_kinds().source_file;
    tree.prune(&engine.lang);
    for id in tree.preorder() {
        let sym = tree.sym_of(id, &engine.lang);
        tree.node_mut(id).sym = sym;
    }
    tree.source = std::sync::Arc::from("");
    tree.compact();
}

pub fn finish(
    engine: &Engine,
    state: &mut State,
    run: &Sentinel,
    report: &mut Report,
) -> Result<(), Error> {
    let (_, rest) = engine.pipeline.split();
    let input = engine.lang.input_set();
    state.linked_from = state.edges.len();
    let paths: Vec<&str> = state
        .trees
        .iter()
        .map(|tree| tree.label.as_str())
        .chain(state.configs.iter().map(|file| file.path.as_str()))
        .collect();
    let mut whole: Vec<Option<Tree>> = engine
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
    let frozen = rest.iter().position(|p| !p.builds()).unwrap_or(rest.len());
    for (at, phase) in rest.iter().enumerate() {
        if at == frozen {
            whole.iter_mut().flatten().for_each(Tree::compact);
        }
        run.check()?;
        let mut obs = observe::open(engine, None);
        observe!(obs, phase_start());
        let seen = TreeSets(phase.walks.0 | phase.reads.0);
        let walked = phase.walks.iter().next().expect("a phase walks a tree set");
        let alone = (!phase.shared() && walked != input).then(|| whole[walked].take());
        if phase.shared() {
            let parts = parts(&state.trees, &whole, input);
            let trees = Trees::Sets(&parts, seen.0);
            let walk: Vec<u32> = phase
                .walks
                .iter()
                .flat_map(|set| trees.range(set))
                .collect();
            let ran = engine::run_shared(phase, trees, &walk, &state.edges, engine, run)?;
            report.skipped.extend(ran.stopped);
            report.rows.extend(ran.out.rows);
            state.edges.extend(ran.out.edges);
        } else if let Some(mut tree) = alone.flatten() {
            let fi = first_index(engine, state, walked);
            {
                let parts = parts(&state.trees, &whole, input);
                let around = Around {
                    sets: &parts,
                    set: walked,
                    reads: phase.reads.0,
                };
                let rules = Some(engine.family_rules);
                let out = engine::run_tree(phase, &mut tree, around, rules, engine, run)?;
                report.rows.extend(out.rows);
                state
                    .edges
                    .extend(out.edges.into_iter().map(|e| e.in_file(fi)));
            }
            whole[walked] = Some(tree);
        } else {
            let parts = parts(&[], &whole, input);
            let around = Around {
                sets: &parts,
                set: input,
                reads: phase.reads.0,
            };
            let done = state
                .trees
                .par_iter_mut()
                .map(|tree| {
                    let mut obs = observe::open(engine, None);
                    observe!(obs, file_start());
                    let done = engine::run_tree(phase, tree, around, None, engine, run);
                    observe!(obs, file_end(&phase.name, &tree.label, tree.len()));
                    done
                })
                .collect::<Result<Vec<_>, Killed>>()?;
            for (fi, out) in done.into_iter().enumerate() {
                report.rows.extend(out.rows);
                state
                    .edges
                    .extend(out.edges.into_iter().map(|e| e.in_file(fi as u32)));
            }
        }
        observe!(obs, phase_end(&phase.name));
    }
    whole.iter_mut().flatten().for_each(Tree::compact);
    state.sets = whole
        .into_iter()
        .map(|tree| tree.into_iter().collect())
        .collect();
    Ok(())
}

/// Each tree set's trees, the files in the set they parse into.
fn parts<'a>(
    files: &'a [Tree],
    whole: &'a [Option<Tree>],
    input: usize,
) -> SmallVec<[&'a [Tree]; 4]> {
    whole
        .iter()
        .enumerate()
        .map(|(set, tree)| match (set == input, tree) {
            (true, _) => files,
            (false, Some(tree)) => std::slice::from_ref(tree),
            (false, None) => &[][..],
        })
        .collect()
}

/// The file index of the first tree of set `set`, every set's trees numbered
/// in order.
fn first_index(engine: &Engine, state: &State, set: usize) -> u32 {
    (0..set)
        .map(|at| match &engine.sets[at] {
            Some(_) => 1,
            None => state.trees.len() as u32,
        })
        .sum()
}

/// The family's source files and manifests, read; unreadable ones are reported.
fn sources(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    report: &mut Report,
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
            None => report.unread_files.push(file.path.to_string()),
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
            None => report.unread_files.push(file.path.to_string()),
        }
    }
    (files, configs)
}

/// A `File` row for every repository file that has no tree, with the reason.
fn unparsed(
    engine: &Engine,
    repository: &orbit_utils::vfs::Vfs<()>,
    state: &mut State,
    report: &Report,
) {
    let parsed: std::collections::HashSet<String> =
        state.trees.iter().map(|t| t.label.clone()).collect();
    let skipped: HashMap<&str, &str> = report
        .skipped
        .iter()
        .map(|k| (k.path.as_str(), k.label.as_ref()))
        .collect();
    for file in repository
        .files()
        .filter(|file| !parsed.contains(file.path.as_ref()))
    {
        let path = file.path.as_ref();
        let reason = match file.decision() {
            orbit_utils::vfs::Decision::List(reason) => format!("skip_{reason}"),
            _ => match skipped.get(path) {
                Some(&"parse") => "skip_timeout_parse".into(),
                Some(&"stack") => "skip_stack_limit".into(),
                Some(&"edges") => "skip_too_many_edges".into(),
                Some(label) => engine
                    .pipeline
                    .skip_reason(label)
                    .unwrap_or("skip_timeout_sentinel")
                    .into(),
                None if report.unread_files.iter().any(|p| p == path) => "fault_file_read".into(),
                None => String::new(),
            },
        };
        state
            .trees
            .push(Tree::unparsed(&engine.lang, path, file.size, &reason));
    }
}
