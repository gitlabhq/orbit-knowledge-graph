use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use code_graph_incremental::driver;
use code_graph_incremental::language::SupportLang;
use rule_engine::Config;
use rule_engine::sentinel::{Budget, Kill, Killed, Sentinel};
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

fn sleeps_past_budget() -> Sentinel {
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    Sentinel::disabled().with_cancellation(Arc::new(move || {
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
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .config(
            Config::UNLIMITED
                .with("file_parse_ms", BUDGET_MS)
                .with("file_rewrite_ms", BUDGET_MS)
                .with("file_link_ms", BUDGET_MS),
        )
        .build()
        .unwrap();

    let (_, report) =
        driver::index(&engine, &common::walk(repo.path()), &sleeps_past_budget()).unwrap();

    assert_eq!(skipped(&report.skipped), Vec::<(&str, &str)>::new());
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
    let limits = Config::UNLIMITED.with("file_rewrite_ms", 0);
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
        .config(limits)
        .build()
        .unwrap();

    let (_, report) =
        driver::index(&engine, &common::walk(repo.path()), &Sentinel::disabled()).unwrap();

    assert_eq!(skipped(&report.skipped), [("rewrite", "table.py")]);
    assert!(matches!(
        report.skipped[0].kill,
        Kill::Timeout {
            budget: Budget::Millis(0),
            ..
        }
    ));
}

fn write_all(root: &Path, files: &[(&str, &str)]) {
    for (path, content) in files {
        std::fs::write(root.join(path), content).unwrap();
    }
}

fn skipped(killed: &[Killed]) -> Vec<(&str, &str)> {
    let mut found: Vec<_> = killed
        .iter()
        .map(|k| (k.label.as_ref(), k.path.as_str()))
        .collect();
    found.sort();
    found
}
