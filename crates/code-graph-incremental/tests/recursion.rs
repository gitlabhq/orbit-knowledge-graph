use code_graph_incremental::engine::modules::core::Core;
use code_graph_incremental::engine::{PipelineSource, Registration, register};
use code_graph_incremental::language::SupportLang;
use code_graph_incremental::{Engine, Limits, Sentinel, driver, frontend};
mod common;

const PIPELINE: &str = "
scopes: []
edges: []
tree_sets: { files: per_file }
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
  applies: { language: javascript }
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

static MODULES: &[Registration] = &[register::<Core>()];

/// Whether the identifier at the bottom of `depth` nested arrays reaches the
/// root through one cached call per level, on a rayon worker's stack.
fn reaches_the_root(depth: usize) -> bool {
    let source = format!("x = {}y{};\n", "[".repeat(depth), "]".repeat(depth));
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .stack_size(driver::WORKER_STACK_BYTES)
        .build()
        .unwrap();
    pool.install(|| {
        let engine = Engine::builder()
            .pipeline(PipelineSource {
                pipeline: PIPELINE,
                modules: &[("javascript.yaml", RULES)],
            })
            .frontend(
                frontend::for_language(SupportLang::JavaScript),
                Some("javascript"),
            )
            .modules(MODULES)
            .limits(Limits::UNLIMITED)
            .build()
            .unwrap();
        let repo = tempfile::tempdir().unwrap();
        std::fs::write(repo.path().join("deep.js"), source).unwrap();
        let (state, report) =
            driver::index(&engine, &common::walk(repo.path()), &Sentinel::disabled()).unwrap();
        assert!(
            report.skipped.is_empty(),
            "{:?}",
            report.skipped.first().map(|k| k.to_string())
        );
        let name = engine.lang.lookup_kind("__name");
        state.session.trees[0]
            .root()
            .descendants()
            .any(|c| c.kind() == name)
    })
}

#[test]
fn recursion_through_cached_calls_runs_a_hundred_thousand_deep_on_a_worker() {
    assert!(reaches_the_root(100_000));
}
