use std::collections::HashSet;
use std::path::Path;

use code_graph_incremental::State;
use code_graph_incremental::driver::{self, SNAPSHOT_VERSION};
use code_graph_incremental::language::SupportLang;
use rule_engine::{Engine, sentinel::Sentinel};
mod common;

const UTILS: &str = "def helper():\n    pass\n";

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
