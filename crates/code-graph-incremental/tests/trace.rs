use code_graph_incremental::driver;
use code_graph_incremental::language::SupportLang;
use rule_engine::{Config, Engine, sentinel::Sentinel};
mod common;

#[test]
fn traced_firing_records_calls_results_and_edges() {
    let temp = tempfile::tempdir().unwrap();
    let repo = std::env::var_os("TRACE_REPO").map_or_else(|| temp.path().to_owned(), Into::into);
    std::fs::write(repo.join("utils.py"), "def helper(x):\n    return x\n").unwrap();
    std::fs::write(
        repo.join("main.py"),
        "from utils import helper\n\ndef run():\n    helper(1)\n",
    )
    .unwrap();
    let out = repo.join("trace.txt");
    if std::env::var_os("CGI_TRACE").is_some() {
        let engine = code_graph_incremental::CodeGraph::engine(SupportLang::Python.group())
            .config(Config::UNLIMITED)
            .build()
            .unwrap();
        driver::index(&engine, &common::walk(&repo), &Sentinel::disabled()).unwrap();
        return;
    }
    let child_with_trace_env = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "traced_firing_records_calls_results_and_edges"])
        .env("CGI_TRACE", "resolve:main.py:*")
        .env("CGI_TRACE_OUT", &out)
        .env("TRACE_REPO", &repo)
        .status()
        .unwrap();
    assert!(child_with_trace_env.success());

    let trace = std::fs::read_to_string(&out).unwrap();
    assert!(
        trace.starts_with("TRACE ==== fire resolve:main.py:"),
        "{trace}"
    );
    for event in [") MISS: ", ") DONE vals ", "  EMIT edge kind "] {
        assert!(trace.contains(event), "no {event:?} in\n{trace}");
    }
}
