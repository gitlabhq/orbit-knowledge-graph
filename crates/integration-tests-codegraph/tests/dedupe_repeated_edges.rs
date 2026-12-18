use std::sync::{Arc, Mutex};

use code_graph::v2::linker::CodeGraph;
use code_graph::v2::types::EdgeKind;
use code_graph::v2::{
    Decision, FileInventory, FileInventoryEntry, GraphConverter, OnBatch, Pipeline, PipelineConfig,
    SinkError,
};

const SOURCE: &str = "class A {
    void helper() {}
    void run() {
        helper();
        helper();
        helper();
    }
}
";

struct CallEdgeCounter(Arc<Mutex<usize>>);

impl GraphConverter for CallEdgeCounter {
    fn convert(
        &self,
        graph: CodeGraph,
    ) -> Result<Vec<(String, arrow::record_batch::RecordBatch)>, SinkError> {
        let calls = graph
            .graph
            .edge_weights()
            .filter(|edge| edge.relationship.edge_kind == EdgeKind::Calls)
            .count();
        *self.0.lock().unwrap() += calls;
        Ok(Vec::new())
    }
}

fn call_edges(dedupe_repeated_edges: bool) -> usize {
    let tmp = tempfile::tempdir().expect("temp dir");
    std::fs::write(tmp.path().join("A.java"), SOURCE).expect("write fixture");
    let inventory = vec![FileInventoryEntry {
        path: "A.java".to_string(),
        size: SOURCE.len() as u64,
        decision: Decision::Parse,
        label: Default::default(),
    }];
    let calls = Arc::new(Mutex::new(0));
    let on_batch: Arc<OnBatch> = Arc::new(|_: &str, _: arrow::record_batch::RecordBatch| Ok(()));

    let result = Pipeline::run(
        tmp.path(),
        Arc::new(FileInventory::new(inventory)),
        PipelineConfig {
            dedupe_repeated_edges,
            ..PipelineConfig::default()
        },
        Arc::new(CallEdgeCounter(calls.clone())),
        on_batch,
    );
    assert!(result.errors.is_empty(), "{:?}", result.errors);

    *calls.lock().unwrap()
}

#[test]
fn repeated_calls_collapse_to_one_edge_by_default() {
    assert_eq!(call_edges(true), 1);
}

#[test]
fn repeated_calls_keep_one_edge_per_call_site_when_dedupe_is_off() {
    assert_eq!(call_edges(false), 3);
}
