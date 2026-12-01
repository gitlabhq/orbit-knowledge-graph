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
fn definitions_carry_their_type_and_name() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("main.py"), MAIN).unwrap();
    let engine = python_env(Config::UNLIMITED);

    let (items, _) = rewrite_repo(&engine, repo.path());

    let tree = &items[0];
    let def_types = ["__class", "__method", "__function"];
    let mut defs: Vec<(String, &str)> = nodes(&engine, tree, "__def")
        .map(|d| {
            let name = d
                .children_of(engine.symbols.lookup_kind("__defname"))
                .next()
                .and_then(|n| n.sym_opt())
                .map(|s| engine.symbols.syms.resolve(s).to_string())
                .unwrap_or_default();
            let def_type = def_types
                .into_iter()
                .find(|t| d.has(engine.symbols.lookup_kind(t)))
                .unwrap_or("");
            (name, def_type)
        })
        .collect();
    defs.sort();
    assert_eq!(
        defs,
        [
            ("Greeter".to_string(), "__class"),
            ("greet".to_string(), "__method"),
            ("run".to_string(), "__function"),
        ]
    );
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

#[test]
fn a_file_over_the_rewrite_budget_is_skipped_and_reported() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("main.py"), MAIN).unwrap();
    let engine = python_env(Config::UNLIMITED.with("file_rewrite_ms", 0));

    let (items, skipped) = rewrite_repo(&engine, repo.path());

    assert_eq!(items[0].root().descendants().count(), 0);
    assert_eq!(skipped.len(), 1);
    assert_eq!(
        (skipped[0].label.as_ref(), skipped[0].path.as_str()),
        ("rewrite", "main.py")
    );
}
