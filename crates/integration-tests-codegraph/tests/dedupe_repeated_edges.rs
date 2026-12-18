use std::sync::{Arc, Mutex};

use code_graph::v2::linker::CodeGraph;
use code_graph::v2::types::EdgeKind;
use code_graph::v2::{
    Decision, FileInventory, FileInventoryEntry, GraphConverter, OnBatch, Pipeline, PipelineConfig,
    SinkError,
};

const JAVA_SOURCE: &str = "class A {
    void helper() {}
    void run() {
        helper();
        helper();
        helper();
    }
}
";

const PY_MODELS: &str = "class UserService:
    def create(self, name):
        pass

class Decoy:
    def create(self):
        pass
";

const PY_FACTORIES: &str = "from models import UserService

def get_user_service():
    return UserService()
";

const PY_HANDLERS: &str = "import requests
from factories import get_user_service

def handle_request():
    svc = get_user_service()
    svc.create(\"alice\")
    svc.create(\"bob\")

def external_call():
    requests.get(\"https://example.com\")
";

const PY_DEDUPED_CALLS: usize = 4;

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

fn call_edges(files: &[(&str, &str)], dedupe_repeated_edges: bool) -> usize {
    let tmp = tempfile::tempdir().expect("temp dir");
    let mut inventory = Vec::new();
    for (path, content) in files {
        std::fs::write(tmp.path().join(path), content).expect("write fixture");
        inventory.push(FileInventoryEntry {
            path: path.to_string(),
            size: content.len() as u64,
            decision: Decision::Parse,
            label: Default::default(),
        });
    }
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
    assert_eq!(call_edges(&[("A.java", JAVA_SOURCE)], true), 1);
}

#[test]
fn repeated_calls_keep_one_edge_per_call_site_when_dedupe_is_off() {
    assert_eq!(call_edges(&[("A.java", JAVA_SOURCE)], false), 3);
}

#[test]
fn cross_file_chain_edge_survives_and_collapses_in_phase_three() {
    let files = [
        ("models.py", PY_MODELS),
        ("factories.py", PY_FACTORIES),
        ("handlers.py", PY_HANDLERS),
    ];
    assert_eq!(call_edges(&files, true), PY_DEDUPED_CALLS);
    assert_eq!(call_edges(&files, false), PY_DEDUPED_CALLS + 1);
}
