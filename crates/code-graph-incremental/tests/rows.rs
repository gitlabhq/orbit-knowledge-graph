use code_graph_incremental::backend::tables::Rows;
use code_graph_incremental::language::SupportLang;
use code_graph_incremental::{driver, frontend};
use rule_engine::modules::core::Core;
use rule_engine::{Engine, sentinel::Sentinel};
use rule_engine::{PipelineSource, Val};
mod common;

const PIPELINE: &str = "
scopes: []
edges: []
tree_sets: { files: per_input }
kinds: [__name, __mount]
modules:
  core:
    kinds: { mount: __mount }
phases:
  - { name: mark, walks: [files] }
  - { name: export, walks: [files], reads: [files] }
layers: [core]
";

const RULES: &str = "
module:
  name: export
  layer: core
  applies: all
rows:
  tagged: [name, tags]
stages:
  mark:
    - stage: mark
      rewrite:
        - '(identifier)': '(__name @$ROOT)'
  export:
    rows:
      - '(__name)': >-
          row(tagged, $ROOT, name: $ROOT, tags: list(\"const\", $ROOT, \"local\"))
";

#[test]
fn a_row_carries_a_list_of_values_as_one_value() {
    let engine = Engine::builder()
        .rules(PipelineSource {
            pipeline: PIPELINE,
            modules: &[("export.yaml", RULES)],
        })
        .source(frontend::for_language(SupportLang::JavaScript), None)
        .module::<Core>()
        .module::<Rows>()
        .build()
        .unwrap();
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("a.js"), "const x = 1;\nconst y = 2;\n").unwrap();
    let (state, report) =
        driver::index(&engine, &common::walk(repo.path()), &Sentinel::disabled()).unwrap();
    let text = |v: Val| match v {
        Val::Sym(s) => engine.symbols.syms.resolve(s).to_string(),
        Val::Node(l) => {
            let tree = &state.session.trees[l.ti.index()];
            engine
                .symbols
                .syms
                .resolve(tree.sym_of(l.node, &engine.symbols))
                .to_string()
        }
        other => panic!("{other:?} is not text"),
    };
    let rows: Vec<Vec<String>> = report
        .rows
        .iter()
        .map(|row| match row.values[1] {
            Some(Val::List(id)) => engine
                .symbols
                .lists
                .get(id)
                .iter()
                .map(|&v| text(v))
                .collect(),
            other => panic!("tags is {other:?}, not a list"),
        })
        .collect();
    assert_eq!(rows, [["const", "x", "local"], ["const", "y", "local"]]);
}
