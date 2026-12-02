use std::path::Path;

use code_graph_incremental::driver;
use code_graph_incremental::driver::State;
use code_graph_incremental::language::SupportLang;
use tree_vm::ext::Kill;
use tree_vm::{Config, Engine, Limits};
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

fn rewrite_repo(engine: &Engine, root: &Path) -> (State, Vec<Kill>) {
    let (state, report) = driver::index(engine, &common::walk(root), &Limits::none()).unwrap();
    (state, report.kills)
}

fn python_env(limits: Config) -> Engine {
    code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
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
    let tree = state.session.nodes().next().unwrap();
    assert_eq!(tree.label(), "main.py");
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
