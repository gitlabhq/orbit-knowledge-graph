//! Resolve work on inputs shaped like the monolith's worst cases, counted by
//! the profiler's per-definition calls, so a per-root fan-out fails.
#![cfg(feature = "profile")]

use code_graph_incremental::driver;
use code_graph_incremental::language::SupportLang;
use rule_engine::Config;
use rule_engine::sentinel::Sentinel;
mod common;

/// Calls of `definition` while walking `tree`, from the profiler's counters.
fn calls(dir: &std::path::Path, tree: &str, definition: &str) -> u64 {
    rule_engine::profile::flush();
    std::fs::read_to_string(dir.join("counters.tsv"))
        .unwrap()
        .lines()
        .skip(1)
        .map(|line| line.split('\t').collect::<Vec<_>>())
        .filter(|row| row[0] == tree && row[2] == definition)
        .map(|row| row[3].parse::<u64>().unwrap())
        .sum()
}

/// Runs `test` again in a child process whose profiler writes to a fresh
/// directory, since the profiler reads `CGI_OBSERVE_DIR` once per process.
fn rerun_observed(test: &str) {
    let observed = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--test-threads=1"])
        .env("CGI_OBSERVE_DIR", observed.path())
        .status()
        .unwrap();
    assert!(status.success(), "{test} failed under the profiler");
}

/// Every directory named `models` is a source root; a required path probes
/// the roots that hold its file, not each of them.
#[test]
fn locate_probes_only_the_roots_that_hold_the_file() {
    let Some(observed) = std::env::var_os("CGI_OBSERVE_DIR") else {
        return rerun_observed("locate_probes_only_the_roots_that_hold_the_file");
    };
    let observed = std::path::PathBuf::from(observed);
    let repo = tempfile::tempdir().unwrap();
    let roots = 200;
    for r in 0..roots {
        let dir = repo.path().join(format!("pack{r}/models"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(format!("thing{r}.rb")),
            format!("class Thing{r}\nend\n"),
        )
        .unwrap();
    }
    let requires: String = (0..roots)
        .map(|r| format!("require \"thing{r}\"\n"))
        .collect();
    std::fs::write(repo.path().join("main.rb"), requires).unwrap();
    let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Ruby.group())
        .config(Config::UNLIMITED)
        .build()
        .unwrap();
    driver::index(&engine, &common::walk(repo.path()), &Sentinel::disabled()).unwrap();

    let probes = calls(&observed, "main.rb", "file_at");
    assert!(
        probes <= 2 * roots,
        "{probes} file_at calls for {roots} requires"
    );
}
