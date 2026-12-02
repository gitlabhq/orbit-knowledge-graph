use std::path::Path;

use code_graph_incremental::driver;
use code_graph_incremental::language::Language;
use tree_vm::{DirStore, Engine, Meter, Session};
mod common;

const MAIN: &str = "from utils import helper\nhelper()\n";
const UTILS: &str = "def helper():\n    pass\n";
const UTILS_EXTRA: &str = "def helper():\n    pass\n\ndef extra():\n    pass\n";

fn write(root: &Path, files: &[(&str, &str)]) {
    for (path, content) in files {
        std::fs::write(root.join(path), content).unwrap();
    }
}

fn index(engine: &Engine, repo: &Path) -> Session {
    driver::index(engine, &common::walk(repo), &Meter::none())
        .unwrap()
        .0
}

#[test]
fn a_block_from_another_snapshot_is_refused_with_an_error() {
    let engine = code_graph_incremental::CodeGraph::engine("python")
        .build()
        .unwrap();
    let saved = |file: &str| {
        let repo = tempfile::tempdir().unwrap();
        write(repo.path(), &[(file, UTILS)]);
        let dir = tempfile::tempdir().unwrap();
        index(&engine, repo.path())
            .save(&engine, DirStore::at(&dir.path().join("graph.bin")))
            .and_then(|pending| pending.commit())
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

    let Err(error) = driver::open(
        &ours.path().join("graph.bin"),
        Language::named("python").unwrap(),
        tree_vm::Config::UNLIMITED,
    ) else {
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

    let Err(error) = driver::open(
        &snapshot,
        Language::named("python").unwrap(),
        tree_vm::Config::UNLIMITED,
    ) else {
        panic!("a v99 snapshot loaded");
    };

    assert!(
        error
            .to_string()
            .starts_with("snapshot format v99; this build reads v"),
        "{error}"
    );
}

#[test]
fn a_failed_reindex_says_the_session_was_dropped() {
    let repo = tempfile::tempdir().unwrap();
    write(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine = code_graph_incremental::CodeGraph::engine("python")
        .build()
        .unwrap();
    let state = index(&engine, repo.path());
    write(repo.path(), &[("utils.py", UTILS_EXTRA)]);
    let cancelled = Meter::none().cancel(std::sync::Arc::new(|| true));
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
