use std::path::Path;

use code_graph_incremental::language::SupportLang;
use code_graph_incremental::{State, driver};
use rule_engine::tree::Cursor;
use rule_engine::tree::EdgeKind;
use rule_engine::{Config, Engine, sentinel::Sentinel};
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

fn write_all(root: &Path, files: &[(&str, &[u8])]) {
    for (path, content) in files {
        std::fs::write(root.join(path), content).unwrap();
    }
}

fn link_repo(engine: &Engine, root: &Path) -> State {
    driver::index(engine, &common::walk(root), &Sentinel::disabled())
        .unwrap()
        .0
}

fn python_env(limits: Config) -> Engine {
    code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .config(limits)
        .build()
        .unwrap()
}

fn label(engine: &Engine, node: Cursor) -> String {
    let sym = node
        .child_sym(engine.symbols.lookup_kind("__defname"))
        .or(node.sym_opt())
        .unwrap_or(0);
    engine.symbols.syms.resolve(sym).to_string()
}

fn edges(engine: &Engine, state: &State, kind: EdgeKind) -> Vec<(String, String)> {
    let mut found: Vec<_> = state
        .session
        .edges()
        .filter(|e| e.kind == kind)
        .map(|e| {
            let tree = &state.session.trees[e.from_fi()];
            (
                label(engine, tree.cursor(e.from_node)),
                label(engine, state.session.trees[e.to_fi()].cursor(e.to_node)),
            )
        })
        .collect();
    found.sort();
    found
}

fn pair(a: &str, b: &str) -> (String, String) {
    (a.into(), b.into())
}

#[test]
fn linking_a_file_yields_its_local_edges() {
    let repo = tempfile::tempdir().unwrap();
    write_all(repo.path(), &[("main.py", MAIN.as_bytes())]);
    let engine = python_env(Config::UNLIMITED);

    let state = link_repo(&engine, repo.path());

    assert!(state.session.edges().all(|e| e.from_fi() == e.to_fi()));
    assert_eq!(
        edges(
            &engine,
            &state,
            engine.symbols.edge_kind("defines").unwrap()
        ),
        [pair("Greeter", "greet")]
    );
    assert_eq!(
        edges(&engine, &state, engine.symbols.edge_kind("calls").unwrap()),
        [pair("run", "Greeter"), pair("run", "greet")],
        "g = Greeter(); g.greet() resolves through the local type"
    );
    assert_eq!(
        edges(
            &engine,
            &state,
            engine.symbols.edge_kind("imports").unwrap()
        ),
        [pair("greet", "helper"), pair("run", "os")],
        "each use of an imported name points at the import"
    );
}
