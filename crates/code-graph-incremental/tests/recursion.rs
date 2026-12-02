use code_graph_incremental::driver;
use code_graph_incremental::language::SupportLang;
use tree_vm::PipelineSource;
use tree_vm::stock::Core;
use tree_vm::{Config, Engine, Limits};
mod common;

const PIPELINE: &str = "
scopes: []
edges: []
tree_sets: { files: per_input }
kinds: [__name, __source_file, __root, __dir, __file, __field, __str, __num, __bool, __obj, __arr, __anchor, __link, __mount]
modules:
  core:
    kinds: { mount: __mount }
layers: [languages]
phases:
  - { name: mark, walks: [files] }
";

const RULES: &str = "
module:
  name: javascript
  layer: languages
  applies: { scope: javascript }
define:
  top(ROOT):
    '(program)': '$ROOT'
    '$P:(_ $ROOT)': 'top($P)'
stages:
  mark:
    - stage: mark
      rewrite:
        - '(identifier) when top($ROOT)': '(__name @$ROOT)'
";

fn reaches_the_root(depth: usize) -> bool {
    let source = format!("x = {}y{};\n", "[".repeat(depth), "]".repeat(depth));
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .stack_size(driver::WORKER_STACK_BYTES)
        .build()
        .unwrap();
    pool.install(|| {
        let engine = Engine::builder()
            .rules(PipelineSource {
                pipeline: PIPELINE,
                modules: &[("javascript.yaml", RULES)],
            })
            .frontend(code_graph_incremental::CodeGraph::languages(&[
                SupportLang::JavaScript,
            ]))
            .module::<Core>()
            .config(Config::UNLIMITED)
            .build()
            .unwrap();
        let repo = tempfile::tempdir().unwrap();
        std::fs::write(repo.path().join("deep.js"), source).unwrap();
        let (state, report) =
            driver::index(&engine, &common::walk(repo.path()), &Limits::none()).unwrap();
        assert!(
            report.skipped.is_empty(),
            "{:?}",
            report.skipped.first().map(|k| k.to_string())
        );
        let name = engine.vocab().known_kind("__name");
        state
            .session
            .nodes()
            .next()
            .unwrap()
            .descendants()
            .any(|c| c.kind() == name)
    })
}

#[test]
fn recursion_through_cached_calls_runs_a_hundred_thousand_deep_on_a_worker() {
    assert!(reaches_the_root(100_000));
}
