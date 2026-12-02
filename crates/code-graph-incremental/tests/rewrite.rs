use std::path::Path;

use code_graph_incremental::driver;
use code_graph_incremental::language::SupportLang;
use rule_engine::tree::{Cursor, Tree};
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

fn nodes<'a>(engine: &Engine, tree: &'a Tree, kind: &str) -> impl Iterator<Item = Cursor<'a>> {
    let kind = engine.symbols.lookup_kind(kind);
    tree.root().descendants().filter(move |c| c.is(kind))
}

fn name_of(engine: &Engine, node: Cursor) -> String {
    let sym = node
        .child_sym(engine.symbols.lookup_kind("__name"))
        .unwrap_or(0);
    engine.symbols.syms.resolve(sym).to_string()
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

#[test]
fn imports_and_calls_become_canonical_nodes() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("main.py"), MAIN).unwrap();
    let engine = python_env(Config::UNLIMITED);

    let (items, _) = rewrite_repo(&engine, repo.path());

    let tree = &items[0];
    let mut imports: Vec<String> = nodes(&engine, tree, "__import")
        .map(|i| name_of(&engine, i))
        .collect();
    imports.sort();
    assert_eq!(imports, ["helper", "os"]);
    assert!(
        nodes(&engine, tree, "__call").count() >= 3,
        "Greeter(), g.greet(), os.getcwd()"
    );
}
