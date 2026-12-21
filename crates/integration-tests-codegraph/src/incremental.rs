use std::sync::Arc;

use code_graph_incremental::pipeline::{Display, Emit, Export, Resolved};
use code_graph_incremental::treesitter::SupportLang;
use code_graph_incremental::{
    Context, Env, Envelope, Killed, Limits, Pipeline, Scalar, State, templates,
};
use duckdb_client::DuckDbClient;
use ontology::Ontology;

struct FixturePolicy;

impl orbit_utils::vfs::Pass for FixturePolicy {
    type Tag = ();

    fn metadata(&self, file: &orbit_utils::vfs::File<'_, ()>) -> orbit_utils::vfs::Decision<()> {
        if file.path.ends_with(".png") || file.path.ends_with(".min.js") {
            orbit_utils::vfs::Decision::List("excluded_extension")
        } else {
            orbit_utils::vfs::Decision::Pending
        }
    }

    fn content(&self, file: &orbit_utils::vfs::File<'_, ()>) -> orbit_utils::vfs::Decision<()> {
        if file.bytes().is_some_and(|bytes| bytes.contains(&0)) {
            orbit_utils::vfs::Decision::List("binary")
        } else {
            orbit_utils::vfs::Decision::Keep(())
        }
    }
}

use super::assertions::{Severity, SkippedFile, TestCase, TestSuite};
use super::runner::create_test_db;
use super::validator::{Failure, load_suite, report, run_suite, write_fixtures, write_suite_files};

fn detect_lang(suite: &TestSuite, paths: &[String]) -> SupportLang {
    if let Some(pipeline) = suite.pipeline.as_deref().filter(|p| *p != "generic") {
        return SupportLang::from_alias(pipeline)
            .unwrap_or_else(|| panic!("suite {:?}: unknown pipeline {pipeline:?}", suite.name));
    }
    let mut langs: Vec<SupportLang> = paths
        .iter()
        .filter_map(|path| SupportLang::from_path(path))
        .collect();
    langs.sort_by_key(|l| <&str>::from(l));
    langs.dedup();
    let families: std::collections::HashSet<_> = langs.iter().map(|l| l.family()).collect();
    match (langs.first(), families.len()) {
        (None, _) => panic!(
            "suite {:?}: no fixture has a known language extension; declare `pipeline:`",
            suite.name
        ),
        (Some(&lang), 1) => lang,
        _ => panic!(
            "suite {:?} mixes families {families:?}; declare `pipeline:`",
            suite.name
        ),
    }
}

fn suite_limits(suite: &TestSuite) -> Limits {
    let limits = match suite.limits.as_deref() {
        None | Some("unlimited") => Limits::UNLIMITED,
        Some("default") => default_limits(),
        Some(other) => panic!("suite {:?}: unknown limits {other:?}", suite.name),
    };
    Limits {
        max_tree_depth: suite.max_tree_depth.unwrap_or(limits.max_tree_depth),
        ..limits
    }
}

fn default_limits() -> Limits {
    let pipeline = orbit_server_config::app::AppConfig::embedded_defaults()
        .engine
        .handlers
        .code_indexing_task
        .pipeline;
    let budget = |ms: u64| if ms == 0 { u64::MAX } else { ms };
    Limits {
        max_files: pipeline.max_files,
        file_parse_ms: budget(pipeline.per_file_parse_timeout_ms),
        file_rewrite_ms: budget(pipeline.per_file_walk_timeout_ms),
        file_link_ms: budget(pipeline.per_file_ssa_timeout_ms),
        file_resolve_ms: budget(pipeline.per_file_timeout_ms),
        cross_file_resolve_ms: budget(pipeline.cross_file_resolve_timeout_ms),
        max_tree_depth: pipeline.max_tree_depth,
        max_cross_file_names: pipeline.max_cross_file_names,
        max_manifest_bytes: pipeline.max_manifest_bytes,
        max_file_edges: pipeline.max_file_edges,
        ..Limits::UNLIMITED
    }
}

pub fn run_incremental_suite(yaml: &str) {
    rayon::ThreadPoolBuilder::new()
        .stack_size(templates::WORKER_STACK_BYTES)
        .build()
        .expect("worker pool")
        .install(|| index_and_check(yaml));
}

fn index_and_check(yaml: &str) {
    let suite = load_suite(yaml);
    let repo = tempfile::tempdir().expect("temp repository");
    let paths: Vec<String> = write_suite_files(&suite, repo.path())
        .into_iter()
        .map(|(path, _)| path)
        .collect();
    let lang_id = detect_lang(&suite, &paths);
    let ontology = Arc::new(Ontology::load_embedded().expect("embedded ontology"));
    let env = Env::with_limits(lang_id, suite_limits(&suite)).expect("rules compile");

    let graph = index_directory(&env, repo.path());
    let (mut state, mut failures, _) = check(
        graph,
        &ontology,
        &suite.tests,
        &suite.skipped,
        &suite.limited,
    );
    let mut env = env;

    for step in &suite.steps {
        if step.snapshot {
            let snapshot = tempfile::tempdir().expect("snapshot directory");
            let snapshot = snapshot.path().join("graph.bin");
            state.save(&env, &snapshot).expect("save snapshot");
            (env, state) = State::load(&snapshot, lang_id).expect("load snapshot");
        }
        for removed in &step.remove {
            std::fs::remove_file(repo.path().join(removed)).ok();
        }
        let mut changed = write_fixtures(&step.add, repo.path());
        changed.extend(write_fixtures(&step.modify, repo.path()));
        let changed = changed.into_iter().map(|(path, _)| path);
        let changes = Arc::new(
            orbit_utils::vfs::Vfs::load(
                orbit_utils::vfs::sources::Diff {
                    root: repo.path(),
                    paths: changed.collect(),
                },
                FixturePolicy,
                Default::default(),
                Default::default(),
            )
            .expect("load changed fixtures"),
        );
        let graph = templates::reindex(Context::new(&env, changes), state, step.remove.clone())
            .expect("suite exceeded the total budget");
        let (next, step_failures, db) = check(graph, &ontology, &step.tests, &[], &[]);
        state = next;
        failures.extend(step_failures);
        if step.matches_fresh_index {
            let fresh_env = Env::with_limits(lang_id, suite_limits(&suite)).expect("rules compile");
            let fresh_graph = index_directory(&fresh_env, repo.path());
            let (_, _, fresh_db) =
                check(fresh_graph, &ontology, &[], &suite.skipped, &suite.limited);
            if let Some(table) = graph_tables(&ontology)
                .into_iter()
                .find(|table| rows(&db, table) != rows(&fresh_db, table))
            {
                failures.push(Failure {
                    test: step.name.clone(),
                    severity: Severity::Error,
                    message: format!(
                        "{table} differs from a fresh index of the same files\nincremental: {}\nfresh: {}",
                        rows(&db, table),
                        rows(&fresh_db, table)
                    ),
                });
            }
        }
    }
    report(&suite, &failures);
}

fn graph_tables(ontology: &Ontology) -> Vec<&str> {
    let entities = ontology
        .local_entity_names()
        .into_iter()
        .filter_map(|name| ontology.get_node(name))
        .map(|node| node.destination_table.as_str());
    entities.chain(ontology.local_edge_table_name()).collect()
}

fn index_directory<'a>(env: &'a Env, root: &std::path::Path) -> Pipeline<'a, Resolved> {
    let repository = Arc::new(
        orbit_utils::vfs::Vfs::load(
            orbit_utils::vfs::sources::Directory(root),
            FixturePolicy,
            Default::default(),
            Default::default(),
        )
        .expect("load fixtures"),
    );
    templates::index(Context::new(env, repository)).expect("suite exceeded the total budget")
}

fn rows(db: &DuckDbClient, table: &str) -> String {
    let batches = db
        .query_arrow(&format!("SELECT * FROM {table} ORDER BY ALL"))
        .expect("query graph table");
    format!("{batches:?}")
}

fn check(
    graph: Pipeline<'_, Resolved>,
    ontology: &Arc<Ontology>,
    tests: &[TestCase],
    skipped: &[SkippedFile],
    limited: &[SkippedFile],
) -> (State, Vec<Failure>, DuckDbClient) {
    let graph = graph.then(Display).expect("display rules compile");
    let report = &graph.context().report;
    assert_files("skipped", &report.skipped, skipped);
    assert_files("limited", &report.limited, limited);
    let envelope = Envelope::new([
        ("project_id", Scalar::Int(1)),
        ("branch", Scalar::Str("main")),
        ("commit_sha", Scalar::Str("test")),
    ]);
    let db = create_test_db().expect("in-memory DuckDB");
    let displayed = graph
        .then(Export { ontology, envelope })
        .expect("export")
        .then(Emit(|table: &str, batch| db.insert_batch(table, &batch)))
        .expect("insert into DuckDB")
        .into_value();
    let suite = TestSuite {
        name: String::new(),
        pipeline: None,
        fixtures: Vec::new(),
        fixture_tree: None,
        trace: false,
        dedupe_repeated_edges: false,
        limits: None,
        max_tree_depth: None,
        skipped: Vec::new(),
        limited: Vec::new(),
        tests: tests.to_vec(),
        steps: Vec::new(),
    };
    let failures = run_suite(&suite, &db, ontology, true);
    (displayed.state, failures, db)
}

fn assert_files(kind: &str, found: &[Killed], expected: &[SkippedFile]) {
    let mut expected: Vec<&SkippedFile> = expected.iter().collect();
    expected.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let mut found: Vec<(&str, &str)> = found
        .iter()
        .map(|killed| (killed.path.as_str(), killed.label.as_ref()))
        .collect();
    found.sort_unstable();
    let matched = found.len() == expected.len()
        && found.iter().zip(&expected).all(|((path, label), file)| {
            *path == file.path && file.label.as_deref().is_none_or(|want| want == *label)
        });
    assert!(
        matched,
        "files the budgets {kind}: {found:?}, expected {expected:?}"
    );
}
