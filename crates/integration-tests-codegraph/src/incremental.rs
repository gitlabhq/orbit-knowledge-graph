//! The same YAML suites, indexed by `code-graph-incremental` instead of
//! `code-graph`: fixtures on disk, production's walk, the full pipeline
//! into a fresh DuckDB, then the suite's queries.

use std::sync::Arc;

use code_graph_incremental::backend::tables::{self, Scope, Tables};
use code_graph_incremental::driver::{self, Report};
use code_graph_incremental::language::SupportLang;
use code_graph_incremental::{Envelope, Error, Scalar, State};
use ontology::Ontology;
use rule_engine::{Config, Engine, sentinel::Sentinel};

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

use std::collections::BTreeMap;

use arrow::record_batch::RecordBatch;

use super::assertions::{GraphCheck, RowsCheck, SkippedFile, TestCase, TestSuite};
use super::validator::create_test_db;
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
    let families: std::collections::HashSet<_> = langs.iter().map(|l| l.group()).collect();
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

fn suite_limits(suite: &TestSuite) -> Config {
    let limits = match suite.limits.as_deref() {
        None | Some("unlimited") => Config::UNLIMITED,
        Some("default") => default_limits(),
        Some(other) => panic!("suite {:?}: unknown limits {other:?}", suite.name),
    };
    let limits = Config {
        max_tree_depth: suite.max_tree_depth.unwrap_or(limits.max_tree_depth),
        ..limits
    };
    suite
        .budgets
        .iter()
        .fold(limits, |limits, (name, &ms)| limits.with(name, ms))
}

/// The production budgets, from the embedded config/default.yaml the
/// server starts from.
fn default_limits() -> Config {
    let pipeline = orbit_server_config::app::AppConfig::embedded_defaults()
        .engine
        .handlers
        .code_indexing_task
        .pipeline;
    let mut limits = Config {
        max_inputs: pipeline.max_files,
        max_tree_depth: pipeline.max_tree_depth,
        max_set_input_bytes: pipeline.max_manifest_bytes,
        max_tree_edges: pipeline.max_file_edges,
        ..Config::UNLIMITED
    };
    for (name, ms) in [
        ("file_parse_ms", pipeline.per_file_parse_timeout_ms),
        ("file_rewrite_ms", pipeline.per_file_walk_timeout_ms),
        ("file_link_ms", pipeline.per_file_ssa_timeout_ms),
        ("file_resolve_ms", pipeline.per_file_timeout_ms),
        (
            "cross_file_resolve_ms",
            pipeline.cross_file_resolve_timeout_ms,
        ),
    ] {
        if ms != 0 {
            limits = limits.with(name, ms);
        }
    }
    limits
}

pub fn run_incremental_suite(yaml: &str) {
    rayon::ThreadPoolBuilder::new()
        .stack_size(driver::WORKER_STACK_BYTES)
        .build()
        .expect("worker pool")
        .install(|| index_and_check(yaml, None))
        .expect("suite exceeded the total budget");
}

/// Runs one suite in the caller's one-thread pool, killing its indexing runs
/// once the suite has spent the step budget of `run`; panics with the
/// suite's failures.
pub fn check_incremental_suite(yaml: &str, run: &Sentinel) -> Result<(), Error> {
    index_and_check(yaml, Some(run))
}

fn index_and_check(yaml: &str, budget: Option<&Sentinel>) -> Result<(), Error> {
    let Some(suite) = load_suite(yaml) else {
        return Ok(());
    };
    let repo = tempfile::tempdir().expect("temp repository");
    let paths: Vec<String> = write_suite_files(&suite, repo.path())
        .into_iter()
        .map(|(path, _)| path)
        .collect();
    let lang_id = detect_lang(&suite, &paths);
    let ontology = Arc::new(Ontology::load_embedded().expect("embedded ontology"));
    let engine = code_graph_incremental::CodeGraph::engine(lang_id.group())
        .config(suite_limits(&suite))
        .build()
        .expect("rules compile");

    let repository = Arc::new(
        orbit_utils::vfs::Vfs::load(
            orbit_utils::vfs::sources::Directory(repo.path()),
            FixturePolicy,
            Default::default(),
            Default::default(),
        )
        .expect("load fixtures"),
    );
    let run = |engine: &Engine| match budget {
        Some(run) => run.clone(),
        None => Sentinel::new("run", "", engine.config.budget("total_ms")),
    };
    let graph = driver::index(&engine, &repository, &run(&engine))?;
    let (mut state, mut failures) = check(
        &engine,
        graph,
        &ontology,
        &suite.tests,
        &suite.rows,
        &suite.graph,
        &suite.skipped,
        &suite.limited,
    );
    let mut engine = engine;
    let snapshots = tempfile::tempdir().expect("snapshot directory");
    let snapshot = snapshots.path().join("graph.bin");

    for step in &suite.steps {
        if step.snapshot {
            if snapshot.exists() {
                state
                    .stage(&engine, &snapshot, &snapshot.with_extension("staged"), None)
                    .and_then(|staged| staged.commit())
                    .expect("stage snapshot");
            } else {
                state.save(&engine, &snapshot).expect("save snapshot");
            }
            (engine, state) = State::load(&snapshot, lang_id).expect("load snapshot");
        }
        for removed in &step.remove {
            std::fs::remove_file(repo.path().join(removed)).ok();
        }
        write_fixtures(&step.add, repo.path());
        write_fixtures(&step.modify, repo.path());
        let changes = Arc::new(
            orbit_utils::vfs::Vfs::load(
                orbit_utils::vfs::sources::Directory(repo.path()),
                FixturePolicy,
                Default::default(),
                Default::default(),
            )
            .expect("load changed fixtures"),
        );
        let graph = driver::reindex(&engine, &changes, state, &run(&engine))?;
        let (next, step_failures) = check(
            &engine,
            graph,
            &ontology,
            &step.tests,
            &step.rows,
            &step.graph,
            &[],
            &[],
        );
        state = next;
        failures.extend(step_failures);
    }
    report(&suite, &failures);
    Ok(())
}

/// Exports the graph into a fresh DuckDB and runs `tests` against it; the
/// graph comes back for the next step.
fn check(
    engine: &Engine,
    (state, report): (State, Report),
    ontology: &Arc<Ontology>,
    tests: &[TestCase],
    rows: &BTreeMap<String, Vec<RowsCheck>>,
    graph: &GraphCheck,
    skipped: &[SkippedFile],
    limited: &[SkippedFile],
) -> (State, Vec<Failure>) {
    assert_files(
        "skipped",
        report
            .skipped
            .iter()
            .map(|k| (k.path.as_str(), k.label.as_ref()))
            .collect(),
        skipped,
    );
    assert_files(
        "limited",
        report
            .limited
            .iter()
            .map(|c| (c.path.as_str(), c.label.as_ref()))
            .collect(),
        limited,
    );
    let envelope = Envelope::new([
        ("project_id", Scalar::Int(1)),
        ("branch", Scalar::Str("main")),
        ("commit_sha", Scalar::Str("test")),
    ]);
    let db = create_test_db().expect("in-memory DuckDB");
    let plan = Tables::load(engine, ontology, &Default::default()).expect("export rules");
    let tables =
        tables::export(engine, &state, &report, &plan, &envelope, &Scope::all()).expect("export");
    let mut failures = check_rows(&tables, rows);
    failures.extend(check_graph(engine, &state, &report, graph));
    for (table, batch) in tables {
        db.insert_batch(&table, &batch).expect("insert into DuckDB");
    }
    let suite = TestSuite {
        name: String::new(),
        pipeline: None,
        fixtures: Vec::new(),
        fixture_tree: None,
        trace: false,
        limits: None,
        max_tree_depth: None,
        budgets: BTreeMap::new(),
        rows: BTreeMap::new(),
        graph: GraphCheck::default(),
        skipped: Vec::new(),
        limited: Vec::new(),
        tests: tests.to_vec(),
        steps: Vec::new(),
    };
    failures.extend(run_suite(&suite, &db, ontology));
    (state, failures)
}

fn failure(test: String, message: String) -> Failure {
    Failure {
        test,
        severity: Default::default(),
        message,
    }
}

fn check_graph(
    engine: &Engine,
    state: &State,
    report: &Report,
    graph: &GraphCheck,
) -> Vec<Failure> {
    let symbols = &engine.symbols;
    let label = |c: rule_engine::tree::Cursor| {
        let sym = c
            .child_sym(symbols.lookup_kind("__defname"))
            .or(c.child_sym(symbols.lookup_kind("__name")))
            .or(c.sym_opt())
            .unwrap_or(0);
        symbols.syms.resolve(sym).to_string()
    };
    let trees = &state.session.trees;
    let mut failures = Vec::new();
    for (kind, want) in &graph.edges {
        let Some(edge_kind) = symbols.edge_kind(kind) else {
            failures.push(failure(format!("edges {kind}"), "no such edge kind".into()));
            continue;
        };
        let mut found: Vec<(String, String)> = state
            .session
            .edges()
            .filter(|e| e.kind == edge_kind)
            .map(|e| {
                (
                    label(trees[e.from_fi()].cursor(e.from_node)),
                    label(trees[e.to_fi()].cursor(e.to_node)),
                )
            })
            .collect();
        found.sort();
        let mut want = want.clone();
        want.sort();
        if found != want {
            failures.push(failure(
                format!("edges {kind}"),
                format!("{found:?}, expected {want:?}"),
            ));
        }
    }
    for (kind, check) in &graph.nodes {
        let k = symbols.lookup_kind(kind);
        let nodes: Vec<_> = trees
            .iter()
            .flat_map(|t| t.root().descendants())
            .filter(|c| c.is(k))
            .collect();
        if let Some(want) = &check.names {
            let mut names: Vec<String> = nodes.iter().map(|&c| label(c)).collect();
            names.sort();
            if &names != want {
                failures.push(failure(
                    format!("nodes {kind}"),
                    format!("{names:?}, expected {want:?}"),
                ));
            }
        }
        if let Some(min) = check.at_least
            && nodes.len() < min
        {
            failures.push(failure(
                format!("nodes {kind}"),
                format!("{} nodes, expected at least {min}", nodes.len()),
            ));
        }
    }
    for check in &graph.counters {
        let mut total = rule_engine::Counts::default();
        for def in &check.sum {
            let c = report
                .counters
                .get(check.tree.as_deref(), &check.phase, def);
            total.calls += c.calls;
            total.hits += c.hits;
            total.misses += c.misses;
            total.cycles += c.cycles;
        }
        for (key, bound, n) in [
            ("calls", &check.calls, total.calls),
            ("hits", &check.hits, total.hits),
            ("misses", &check.misses, total.misses),
            ("cycles", &check.cycles, total.cycles),
        ] {
            if let Some(bound) = bound
                && !bound.holds(n)
            {
                let at = check.tree.as_deref().unwrap_or("every tree");
                failures.push(failure(
                    format!("counters {} {:?} {key} in {at}", check.phase, check.sum),
                    format!("{n}, expected {bound:?}"),
                ));
            }
        }
    }
    failures
}

/// Fails each `rows` check the exported tables break.
fn check_rows(
    tables: &[(String, RecordBatch)],
    checks: &BTreeMap<String, Vec<RowsCheck>>,
) -> Vec<Failure> {
    let mut failures = Vec::new();
    for (table, checks) in checks {
        let batches: Vec<&RecordBatch> = tables
            .iter()
            .filter(|(name, _)| name == table)
            .map(|(_, batch)| batch)
            .collect();
        if batches.is_empty() {
            failures.push(failure(format!("rows {table}"), "no such table".into()));
            continue;
        }
        for check in checks {
            let test = format!("rows {table} {:?}", check.columns);
            match table_rows(&batches, check) {
                Err(message) => failures.push(failure(test, message)),
                Ok(found) => {
                    if let Some(want) = check.equals.as_ref().filter(|want| **want != found) {
                        failures.push(failure(
                            test.clone(),
                            format!("{found:?}, expected {want:?}"),
                        ));
                    }
                    if let Some(want) = check.count.filter(|want| *want != found.len()) {
                        failures.push(failure(
                            test,
                            format!("{} rows, expected {want}", found.len()),
                        ));
                    }
                }
            }
        }
    }
    failures
}

fn table_rows(batches: &[&RecordBatch], check: &RowsCheck) -> Result<Vec<Vec<String>>, String> {
    let shown: Vec<&String> = check.columns.iter().chain(check.filter.keys()).collect();
    let mut found = Vec::new();
    for batch in batches {
        let columns = shown
            .iter()
            .map(|name| {
                batch
                    .column_by_name(name)
                    .ok_or_else(|| format!("no column {name}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            let values: Vec<String> = columns
                .iter()
                .map(|array| {
                    arrow::util::display::array_value_to_string(array.as_ref(), row)
                        .map_err(|e| e.to_string())
                })
                .collect::<Result<_, _>>()?;
            let (kept, filtered) = values.split_at(check.columns.len());
            if check
                .filter
                .values()
                .zip(filtered)
                .all(|(want, got)| want == got)
            {
                found.push(kept.to_vec());
            }
        }
    }
    found.sort();
    if check.distinct {
        found.dedup();
    }
    Ok(found)
}

/// Fails unless the files the budgets `kind` (skipped or limited) are the
/// `expected` ones, each with its label when the suite names one.
fn assert_files(kind: &str, mut found: Vec<(&str, &str)>, expected: &[SkippedFile]) {
    let mut expected: Vec<&SkippedFile> = expected.iter().collect();
    expected.sort_unstable_by(|a, b| a.path.cmp(&b.path));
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
