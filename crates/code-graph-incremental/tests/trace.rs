use code_graph_incremental::driver;
use tree_vm::{Config, Meter, Tsv};
mod common;

#[test]
fn observer_times_plan_nodes_and_tasks_by_name() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("main.py"), "def run():\n    return 1\n").unwrap();
    let out = tempfile::tempdir().unwrap();
    let tsv = Tsv::new(out.path(), std::time::Duration::from_secs(60)).unwrap();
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
    tsv.flush();

    let read = |s: &str| std::fs::read_to_string(out.path().join(format!("{s}.tsv"))).unwrap();
    let plan = read("plan");
    assert!(plan.lines().any(|l| l.contains("\tscan\t")), "{plan}");
    let nodes = read("nodes");
    assert!(nodes.lines().count() > 1, "{nodes}");
    let tasks = read("tasks");
    assert!(tasks.lines().any(|l| l.contains("\tmain.py\t")), "{tasks}");
}
