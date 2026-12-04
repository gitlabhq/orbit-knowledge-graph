use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use code_graph_incremental::driver;
use tree_vm::Config;
use tree_vm::Meter;
use tree_vm::ext::{Axis, Stop};
mod common;

const MAIN: &str = "\
from utils import helper

class Greeter:
    def greet(self, name):
        return helper(name)
";

const UTILS: &str = "\
def helper(x):
    return x

class Store:
    pass
";

const BUDGET_MS: u64 = 200;

fn sleeps_past_budget() -> Meter {
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    Meter::none().cancel(Arc::new(move || {
        if calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 3 {
            std::thread::sleep(Duration::from_millis(BUDGET_MS + 50));
        }
        false
    }))
}

#[test]
fn per_file_budgets_count_thread_cpu_time_not_time_asleep() {
    let repo = tempfile::tempdir().unwrap();
    write_all(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine =
        code_graph_incremental::engine(&code_graph_incremental::language::members("python"))
            .config(
                Config::UNLIMITED
                    .budget("file_parse_ms", BUDGET_MS)
                    .budget("file_rewrite_ms", BUDGET_MS)
                    .budget("file_link_ms", BUDGET_MS),
            )
            .build()
            .unwrap();

    let (_, report) = driver::index(
        &engine,
        tree_vm::Session::default(),
        &common::walk(repo.path()),
        &driver::content_print,
        &sleeps_past_budget(),
    )
    .unwrap();

    assert_eq!(skipped(&kills(report)), Vec::<(&str, &str)>::new());
}

fn repeat(n: usize, text: &str) -> String {
    (0..n)
        .map(|i| text.replace("{i}", &i.to_string()))
        .collect()
}

#[test]
fn a_time_budget_kills_with_its_label() {
    let repo = tempfile::tempdir().unwrap();
    let table = format!(
        "TABLE = {{\n{}}}\n\ndef lookup(key):\n    return TABLE[key]\n",
        repeat(200, "    'k{i}': {i},\n")
    );
    write_all(repo.path(), &[("table.py", &table)]);
    let limits = Config::UNLIMITED.budget("file_rewrite_ms", 0);
    let engine =
        code_graph_incremental::engine(&code_graph_incremental::language::members("python"))
            .config(limits)
            .build()
            .unwrap();

    let (_, report) = driver::index(
        &engine,
        tree_vm::Session::default(),
        &common::walk(repo.path()),
        &driver::content_print,
        &Meter::none(),
    )
    .unwrap();
    let kills = kills(report);

    assert_eq!(skipped(&kills), [("rewrite", "table.py")]);
    assert_eq!((kills[0].axis, kills[0].limit), (Axis::Millis, 0));
}

fn write_all(root: &Path, files: &[(&str, &str)]) {
    for (path, content) in files {
        std::fs::write(root.join(path), content).unwrap();
    }
}

fn kills(report: code_graph_incremental::Report) -> Vec<Stop> {
    report.failures.into_iter().filter_map(|f| f.stop).collect()
}

fn skipped(killed: &[Stop]) -> Vec<(&str, &str)> {
    let mut found: Vec<_> = killed
        .iter()
        .map(|k| (k.label.as_ref(), k.name.as_str()))
        .collect();
    found.sort();
    found
}
