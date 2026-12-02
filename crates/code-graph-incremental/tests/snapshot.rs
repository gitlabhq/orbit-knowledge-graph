use std::collections::HashSet;
use std::path::Path;

use code_graph_incremental::State;
use code_graph_incremental::driver::{self, SNAPSHOT_VERSION};
use code_graph_incremental::language::SupportLang;
use rule_engine::{Engine, sentinel::Sentinel};
mod common;

const MAIN: &str = "from utils import helper\nhelper()\n";
const UTILS: &str = "def helper():\n    pass\n";
const UTILS_EXTRA: &str = "def helper():\n    pass\n\ndef extra():\n    pass\n";

fn write(root: &Path, files: &[(&str, &str)]) {
    for (path, content) in files {
        std::fs::write(root.join(path), content).unwrap();
    }
}

fn index(engine: &Engine, repo: &Path) -> State {
    driver::index(engine, &common::walk(repo), &Sentinel::disabled())
        .unwrap()
        .0
}

fn reindex(engine: &Engine, state: State, repo: &Path, removed: &[&str]) -> State {
    for path in removed {
        std::fs::remove_file(repo.join(path)).unwrap();
    }
    driver::reindex(engine, &common::walk(repo), state, &Sentinel::disabled())
        .unwrap()
        .0
}

fn save_and_load(engine: &Engine, state: &State) -> (Engine, State) {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("graph.bin");
    state.save(engine, &snapshot).unwrap();
    State::load(&snapshot, SupportLang::Python).unwrap()
}

fn files(state: &State) -> HashSet<String> {
    state
        .session
        .trees
        .iter()
        .map(|t| t.label.clone())
        .collect()
}

fn def_names(state: &State, engine: &Engine) -> Vec<String> {
    let mut names: Vec<String> = state
        .session
        .trees
        .iter()
        .flat_map(|t| t.root().descendants())
        .filter(|c| c.is(engine.symbols.lookup_kind("__def")))
        .filter_map(|c| c.child_sym(engine.symbols.lookup_kind("__defname")))
        .map(|s| engine.symbols.syms.resolve(s).to_string())
        .collect();
    names.sort();
    names
}

fn cross_file_edges(state: &State) -> usize {
    state
        .session
        .edges()
        .filter(|e| e.from_tree != e.to_tree)
        .count()
}

#[test]
fn a_snapshot_round_trips_the_graph() {
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let state = index(&engine, repo.path());

    let (_, loaded) = save_and_load(&engine, &state);

    assert_eq!(files(&loaded), files(&state));
    assert_eq!(
        loaded.session.edges().count(),
        state.session.edges().count()
    );
    for (before, after) in state.session.trees.iter().zip(&loaded.session.trees) {
        assert_eq!(
            (before.label.as_str(), before.node_count()),
            (after.label.as_str(), after.node_count())
        );
    }
    assert_eq!(
        (&state.session.own, &state.session.group),
        (&loaded.session.own, &loaded.session.group)
    );
}

/// The rules compiled against a restored interner must agree with the ids in
/// the graph, or the first reindex after a load displays the wrong names.
#[test]
fn reindex_after_load_keeps_resolution_and_names() {
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let state = index(&engine, repo.path());
    let before = cross_file_edges(&state);
    assert!(before > 0);

    let (engine, loaded) = save_and_load(&engine, &state);
    write(repo.path(), &[("utils.py", UTILS_EXTRA)]);
    let updated = reindex(&engine, loaded, repo.path(), &[]);

    assert_eq!(files(&updated), files(&state));
    assert_eq!(
        cross_file_edges(&updated),
        before,
        "the import still resolves"
    );
    assert_eq!(def_names(&updated, &engine), ["extra", "helper"]);
}

#[test]
fn a_failed_reindex_says_the_session_was_dropped() {
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let state = index(&engine, repo.path());
    write(repo.path(), &[("utils.py", UTILS_EXTRA)]);
    let cancelled = Sentinel::disabled().with_cancellation(std::sync::Arc::new(|| true));
    let Err(error) = driver::reindex(&engine, &common::walk(repo.path()), state, &cancelled) else {
        panic!("a cancelled reindex fails");
    };
    assert!(matches!(
        error,
        code_graph_incremental::Error::Reindex { .. }
    ));
    assert!(
        error
            .to_string()
            .contains("reload the last snapshot or reindex")
    );
}

#[test]
fn removed_files_leave_the_graph_and_dependents_are_revisited() {
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let state = index(&engine, repo.path());
    let (engine, loaded) = save_and_load(&engine, &state);

    let updated = reindex(&engine, loaded, repo.path(), &["utils.py"]);

    assert_eq!(files(&updated), HashSet::from(["main.py".to_string()]));
    assert_eq!(def_names(&updated, &engine), Vec::<String>::new());
    assert_eq!(cross_file_edges(&updated), 0, "nothing left to resolve to");
    assert!(
        updated
            .session
            .edges()
            .all(|e| e.from_fi() == 0 && e.to_fi() == 0)
    );
}

#[test]
fn saving_after_a_one_file_edit_rewrites_one_block() {
    let repo = tempfile::tempdir().unwrap();
    let sources: Vec<(String, String)> = (0..300)
        .map(|i| (format!("m{i}.py"), format!("def f{i}():\n    pass\n")))
        .collect();
    let sources: Vec<(&str, &str)> = sources
        .iter()
        .map(|(path, content)| (path.as_str(), content.as_str()))
        .collect();
    write(repo.path(), &sources);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("graph.bin");
    let blocks = || -> HashSet<String> {
        std::fs::read_dir(dir.path().join("graph.blocks"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    };

    index(&engine, repo.path())
        .save(&engine, &snapshot)
        .unwrap();
    let before = blocks();
    let (engine, loaded) = State::load(&snapshot, SupportLang::Python).unwrap();
    write(repo.path(), &[("m7.py", "def f7():\n    return 1\n")]);
    reindex(&engine, loaded, repo.path(), &[])
        .save(&engine, &snapshot)
        .unwrap();
    let after = blocks();

    assert!(before.len() > 1, "300 files fill more than one block");
    assert_eq!(before.difference(&after).count(), 1);
    assert_eq!(after.difference(&before).count(), 1);
    let (_, reloaded) = State::load(&snapshot, SupportLang::Python).unwrap();
    assert_eq!(reloaded.session.trees.len(), 300);
}

#[test]
fn a_block_from_another_snapshot_is_refused_with_an_error() {
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let saved = |file: &str| {
        let repo = tempfile::tempdir().unwrap();
        write(repo.path(), &[(file, UTILS)]);
        let dir = tempfile::tempdir().unwrap();
        index(&engine, repo.path())
            .save(&engine, &dir.path().join("graph.bin"))
            .unwrap();
        dir
    };
    let block = |dir: &Path| {
        std::fs::read_dir(dir.join("graph.blocks"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path()
    };
    let (ours, theirs) = (saved("ours.py"), saved("theirs.py"));
    std::fs::copy(block(theirs.path()), block(ours.path())).unwrap();

    let Err(error) = State::load(&ours.path().join("graph.bin"), SupportLang::Python) else {
        panic!("a block from another snapshot loaded");
    };

    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("theirs.py"), "{error}");
}

#[test]
fn a_snapshot_from_another_format_version_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("graph.bin");
    let mut file = zstd::Encoder::new(std::fs::File::create(&snapshot).unwrap(), 3).unwrap();
    std::io::Write::write_all(&mut file, &99u32.to_le_bytes()).unwrap();
    std::io::Write::write_all(&mut file, b"whatever came after").unwrap();
    file.finish().unwrap();

    let Err(error) = State::load(&snapshot, SupportLang::Python) else {
        panic!("a v99 snapshot loaded");
    };

    assert_eq!(
        error.to_string(),
        format!("snapshot format v99; this build reads v{SNAPSHOT_VERSION}")
    );
}

fn reindex_and_stage(snapshot: &Path, repo: &Path, removed: &[&str]) -> (Engine, State) {
    let (engine, loaded) = State::load(snapshot, SupportLang::Markdown).unwrap();
    for path in removed {
        std::fs::remove_file(repo.join(path)).unwrap();
    }
    let (state, _) =
        driver::reindex(&engine, &common::walk(repo), loaded, &Sentinel::disabled()).unwrap();
    let staged = snapshot.with_extension("staged");
    state
        .stage(&engine, snapshot, &staged, None)
        .unwrap()
        .commit()
        .unwrap();
    (engine, state)
}

fn links(engine: &Engine, state: &State) -> HashSet<(String, String)> {
    state
        .session
        .edges()
        .filter(|edge| Some(edge.kind) == engine.symbols.edge_kind("links"))
        .map(|edge| {
            (
                state.session.trees[edge.from_tree.index()].label.clone(),
                state.session.trees[edge.to_tree.index()].label.clone(),
            )
        })
        .collect()
}

#[test]
fn link_targets_removed_or_added_in_another_block_update_the_source_block() {
    let block_of = |label: &str| twox_hash::XxHash3_64::oneshot(label.as_bytes()) % 2;
    let other_block = |prefix: &str| {
        (0..)
            .map(|i| format!("{prefix}{i}.md"))
            .find(|label| block_of(label) != block_of("index.md"))
            .unwrap()
    };
    let (removed, added) = (other_block("gone"), other_block("new"));
    let mut sources: Vec<(String, String)> = (0..100)
        .map(|i| (format!("t{i}.md"), "# T\n".to_string()))
        .collect();
    sources.push((removed.clone(), "# Gone\n".to_string()));
    sources.push((
        "index.md".to_string(),
        format!("[gone]({removed}) [new]({added}) [t](t0.md)\n"),
    ));
    let sources: Vec<(&str, &str)> = sources
        .iter()
        .map(|(path, content)| (path.as_str(), content.as_str()))
        .collect();
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &sources);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Markdown.group())
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("graph.bin");
    index(&engine, repo.path())
        .save(&engine, &snapshot)
        .unwrap();

    let (_, state) = reindex_and_stage(&snapshot, repo.path(), &[&removed]);
    let (_, reloaded) = State::load(&snapshot, SupportLang::Markdown).unwrap();
    assert_eq!(links(&engine, &reloaded), links(&engine, &state));

    write(repo.path(), &[(&added, "# New\n")]);
    let (_, state) = reindex_and_stage(&snapshot, repo.path(), &[]);
    let (_, reloaded) = State::load(&snapshot, SupportLang::Markdown).unwrap();
    assert!(links(&engine, &state).contains(&("index.md".to_string(), added.clone())));
    assert_eq!(links(&engine, &reloaded), links(&engine, &state));
}

#[test]
fn a_save_after_a_one_file_change_writes_only_that_file_s_block() {
    let sources: Vec<(String, String)> = (0..300)
        .map(|i| (format!("m{i}.py"), format!("def f{i}():\n    pass\n")))
        .collect();
    let sources: Vec<(&str, &str)> = sources
        .iter()
        .map(|(path, content)| (path.as_str(), content.as_str()))
        .collect();
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &sources);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("graph.bin");
    index(&engine, repo.path())
        .save(&engine, &snapshot)
        .unwrap();
    let blocks = || -> HashSet<std::path::PathBuf> {
        std::fs::read_dir(dir.path().join("graph.blocks"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect()
    };
    let before = blocks();

    let (engine, loaded) = State::load(&snapshot, SupportLang::Python).unwrap();
    write(repo.path(), &[("m7.py", "def g():\n    pass\n")]);
    let state = reindex(&engine, loaded, repo.path(), &[]);
    let touched = state
        .session
        .trees
        .iter()
        .position(|t| t.label == "m7.py")
        .map(|ti| rule_engine::Id::new(ti as u32))
        .into_iter()
        .collect();
    let staged = snapshot.with_extension("staged");
    state
        .stage(&engine, &snapshot, &staged, Some(&touched))
        .unwrap()
        .commit()
        .unwrap();

    let after = blocks();
    assert!(before.len() >= 4, "{} blocks", before.len());
    assert_eq!(after.difference(&before).count(), 1);
    assert_eq!(after.len(), before.len());
    let (_, reloaded) = State::load(&snapshot, SupportLang::Python).unwrap();
    assert_eq!(files(&reloaded), files(&state));
}

#[test]
fn a_dropped_stage_leaves_the_live_snapshot_and_its_blocks_as_they_were() {
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &[("a.py", "def f():\n    pass\n")]);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("graph.bin");
    index(&engine, repo.path())
        .save(&engine, &snapshot)
        .unwrap();
    let listing = || walkdir(dir.path());
    let before = listing();

    let (engine, loaded) = State::load(&snapshot, SupportLang::Python).unwrap();
    write(repo.path(), &[("a.py", "def g():\n    pass\n")]);
    let state = reindex(&engine, loaded, repo.path(), &[]);
    let staged = state
        .stage(&engine, &snapshot, &snapshot.with_extension("staged"), None)
        .unwrap();
    assert_ne!(listing(), before);
    drop(staged);

    assert_eq!(listing(), before);
}

fn walkdir(dir: &std::path::Path) -> HashSet<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .flat_map(|entry| {
            let path = entry.unwrap().path();
            match path.is_dir() {
                true => walkdir(&path),
                false => HashSet::from([path]),
            }
        })
        .collect()
}
