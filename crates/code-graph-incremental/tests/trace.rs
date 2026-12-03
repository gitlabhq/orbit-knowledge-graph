use code_graph_incremental::driver;
use code_graph_incremental::language::Language;
use tree_vm::{Config, Meter, Tsv};
mod common;

#[test]
fn traced_firing_records_calls_results_and_edges() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(
        repo.path().join("utils.py"),
        "def helper(x):\n    return x\n",
    )
    .unwrap();
    std::fs::write(
        repo.path().join("main.py"),
        "from utils import helper\n\ndef run():\n    helper(1)\n",
    )
    .unwrap();
    let out = tempfile::tempdir().unwrap();
    let tsv = Tsv::new(
        out.path(),
        std::time::Duration::from_secs(60),
        "resolve:main.py:*",
    )
    .unwrap();
    let engine = code_graph_incremental::CodeGraph::engine("python")
        .config(Config::UNLIMITED)
        .observer(tsv.clone())
        .build()
        .unwrap();
    driver::index(
        &engine,
        "python",
        tree_vm::Session::default(),
        &common::walk(repo.path()),
        &driver::content_print,
        &Meter::none(),
    )
    .unwrap();
    tsv.flush();

    let trace = std::fs::read_to_string(out.path().join("trace.tsv")).unwrap();
    assert!(
        trace.starts_with("TRACE ==== fire resolve:main.py:"),
        "{trace}"
    );
    for event in [") MISS: ", ") DONE vals ", "  EMIT edge kind "] {
        assert!(trace.contains(event), "no {event:?} in\n{trace}");
    }
}
