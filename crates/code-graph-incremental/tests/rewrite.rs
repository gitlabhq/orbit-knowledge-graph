use std::path::Path;

use code_graph_incremental::driver;
use code_graph_incremental::language::SupportLang;
use rule_engine::tree::Tree;
use rule_engine::{Config, Engine, sentinel::Killed, sentinel::Sentinel};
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

fn rewrite_repo(engine: &Engine, root: &Path) -> (Vec<Tree>, Vec<Killed>) {
    let (state, report) =
        driver::index(engine, &common::walk(root), &Sentinel::disabled()).unwrap();
    (state.session.trees.clone(), report.skipped)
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

    let (items, skipped) = rewrite_repo(&engine, repo.path());

    assert!(skipped.is_empty());
    let tree = &items[0];
    assert_eq!(tree.label, "main.py");
    assert!(
        tree.source.is_empty(),
        "source text is dropped after rewriting"
    );
    let foreign: Vec<_> = tree
        .root()
        .descendants()
        .filter(|c| !engine.symbols.in_vocabulary(c.kind()))
        .map(|c| engine.symbols.kinds.resolve(c.kind() as u32).to_string())
        .collect();
    assert!(foreign.is_empty(), "language nodes survived: {foreign:?}");
}
