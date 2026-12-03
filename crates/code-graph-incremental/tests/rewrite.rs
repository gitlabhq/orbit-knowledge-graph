use std::path::Path;

use code_graph_incremental::driver;
use tree_vm::ext::Stop;
use tree_vm::{Config, Engine, Meter, Session};
mod common;

const MAIN: &str = "\
import os
from utils import helper

class Greeter:
    def greet(self, name):
        return helper(name)

def run():
    g = Greeter()
    g.greet(os.getcwd())
";

fn rewrite_repo(engine: &Engine, root: &Path) -> (Session, Vec<Stop>) {
    let (state, report) = driver::index(
        engine,
        Session::default(),
        &common::walk(root),
        &driver::content_print,
        &Meter::none(),
    )
    .unwrap();
    let kills = report.failures.into_iter().filter_map(|f| f.stop).collect();
    (state, kills)
}

fn python_env(limits: Config) -> Engine {
    code_graph_incremental::engine(&code_graph_incremental::language::members("python"))
        .config(limits)
        .build()
        .unwrap()
}

#[test]
fn a_python_file_rewrites_into_only_canonical_nodes() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("main.py"), MAIN).unwrap();
    let engine = python_env(Config::UNLIMITED);

    let (state, skipped) = rewrite_repo(&engine, repo.path());

    assert!(skipped.is_empty());
    let tree = state.nodes().next().unwrap();
    assert_eq!(tree.name(), "main.py");
    assert!(
        tree.source().is_empty(),
        "source text is dropped after rewriting"
    );
    let vocab = engine.vocab();
    let foreign: Vec<_> = tree
        .descendants()
        .filter(|c| !vocab.in_vocabulary(c.kind()))
        .map(|c| vocab.kind_name(c.kind()).to_string())
        .collect();
    assert!(foreign.is_empty(), "language nodes survived: {foreign:?}");
}
