use code_graph_incremental::driver;
use tree_vm::stock::Core;
use tree_vm::{Config, Engine, Meter};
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
            .rules(tree_vm::PipelineSource {
                pipeline: PIPELINE,
                modules: &[("javascript.yaml", RULES)],
                routing: tree_vm::Routing {
                    routes: vec![tree_vm::Route {
                        name: "javascript".into(),
                        reads: Vec::new(),
                        embeds: Vec::new(),
                        sees: Vec::new(),
                    }],
                    rules: vec![tree_vm::Rule {
                        route: "javascript".into(),
                        any: vec![tree_vm::Pattern::Tail("js".into())],
                        except: Vec::new(),
                    }],
                    ..Default::default()
                },
            })
            .frontend(code_graph_incremental::CodeGraph::default())
            .module::<Core>()
            .config(Config::UNLIMITED)
            .build()
            .unwrap();
        let repo = tempfile::tempdir().unwrap();
        std::fs::write(repo.path().join("deep.js"), source).unwrap();
        let (state, report) = driver::index(
            &engine,
            tree_vm::Session::default(),
            &common::walk(repo.path()),
            &driver::content_print,
            &Meter::none(),
        )
        .unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures.first());
        let name = engine.vocab().known_kind("__name");
        state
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
