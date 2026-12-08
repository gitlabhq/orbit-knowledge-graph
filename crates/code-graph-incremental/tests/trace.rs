use code_graph_incremental::driver;
use tree_vm::{Config, Meter};
mod common;

#[test]
fn observer_writes_rows_and_phases() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("main.py"), "def run():\n    return 1\n").unwrap();
    let out = tempfile::tempdir().unwrap();
    let tsv = driver::Tsv::new(out.path()).unwrap();
    let engine =
        code_graph_incremental::engine(&code_graph_incremental::language::members("python"))
            .config(Config::UNLIMITED)
            .observer(tsv.clone())
            .build()
            .unwrap();
    driver::index(
        &engine,
        tree_vm::Session::default(),
        &common::walk(repo.path()),
        &driver::content_print,
        &Meter::none(),
    )
    .unwrap();
    tsv.flush().unwrap();

    let read = |s: &str| std::fs::read_to_string(out.path().join(format!("{s}.tsv"))).unwrap();
    let rows = read("rows");
    assert!(rows.lines().any(|l| l.contains("\tmain.py\t")), "{rows}");
    let phases = read("phases");
    assert!(phases.lines().count() > 1, "{phases}");
}
