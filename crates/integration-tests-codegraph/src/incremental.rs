use std::sync::Arc;

use code_graph_incremental::backend::tables::{self, Scope, Tables};
use code_graph_incremental::driver::{self, Report};
use code_graph_incremental::language::Language;
use code_graph_incremental::{Envelope, Error, Scalar};
use ontology::Ontology;
use tree_vm::ext::Stop;
use tree_vm::{Config, Counters, Engine, Event, Meter, Observer, Session};

/// Collects every stop and call count the engine reports, and forwards each event to `inner`.
#[derive(Default)]
struct Stops {
    seen: std::sync::Mutex<(Vec<Stop>, Counters, u64)>,
    inner: Option<Arc<dyn Observer>>,
}

impl Stops {
    fn take(&self) -> (Vec<Stop>, Counters, u64) {
        std::mem::take(&mut self.seen.lock().expect("stops"))
    }
}

impl Observer for Stops {
    fn on(&self, group: &str, e: Event<'_>) {
        match e {
            Event::Killed(stop) => self.seen.lock().expect("stops").0.push(stop.clone()),
            Event::Counted {
                node,
                tree,
                function,
                counts,
            } => (self.seen.lock().expect("stops").1).add(tree, node, function, &counts),
            Event::Requeued { .. } => self.seen.lock().expect("stops").2 += 1,
            _ => {}
        }
        if let Some(inner) = &self.inner {
            inner.on(group, e);
        }
    }
}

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

use super::assertions::{Expect, GraphCheck, RowsCheck, Scaling, SkippedFile, TestCase, TestSuite};
use super::validator::create_test_db;
use super::validator::{
    Failure, load_suite, report, run_suite, suite_at, write_fixtures, write_suite_files,
};

fn detect_lang(suite: &TestSuite, paths: &[String]) -> Language {
    if let Some(pipeline) = suite.pipeline.as_deref().filter(|p| *p != "generic") {
        return Language::from_alias(pipeline)
            .unwrap_or_else(|| panic!("suite {:?}: unknown pipeline {pipeline:?}", suite.name));
    }
    let mut langs: Vec<Language> = paths
        .iter()
        .filter_map(|path| Language::from_path(path))
        .collect();
    langs.sort_by_key(|l| l.name());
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
        .fold(limits, |limits, (name, &ms)| limits.budget(name, ms))
}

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
        (
            "cross_file_resolve_ms",
            pipeline.cross_file_resolve_timeout_ms,
        ),
    ] {
        if ms != 0 {
            limits = limits.budget(name, ms);
        }
    }
    limits
}

pub fn run_incremental_suite(yaml: &str) {
    rayon::ThreadPoolBuilder::new()
        .stack_size(driver::WORKER_STACK_BYTES)
        .build()
        .expect("worker pool")
        .install(|| index_and_check(yaml, &Meter::none()))
        .expect("suite exceeded the total budget");
}

pub fn check_incremental_suite(yaml: &str, run: &Meter) -> Result<(), Error> {
    index_and_check(yaml, run)
}

fn index_and_check(yaml: &str, run: &Meter) -> Result<(), Error> {
    let Some(suite) = load_suite(yaml) else {
        return Ok(());
    };
    let ontology = Arc::new(Ontology::load_embedded().expect("embedded ontology"));
    #[cfg(feature = "profile")]
    let inner = std::env::var_os("CGI_OBSERVE_DIR").map(|dir| {
        let name = suite
            .name
            .replace(|c: char| !c.is_ascii_alphanumeric(), "_");
        let dir = std::path::Path::new(&dir).join(name);
        driver::observe(&dir).expect("observer")
    });
    #[cfg(not(feature = "profile"))]
    let inner = None;
    let stops = Arc::new(Stops {
        inner,
        ..Stops::default()
    });
    let indexed = Indexed::new(&suite, &stops, run)?;
    let Indexed {
        repo,
        mut engine,
        graph,
        build,
    } = indexed;
    let seen = stops.take();
    let mut scaling_failures = Vec::new();
    if let Some(scaling) = &suite.scaling {
        assert!(
            suite.steps.is_empty(),
            "suite {:?}: scaling with steps",
            suite.name
        );
        let doubled = suite_at(yaml, 2 * scaling.n);
        Indexed::new(&doubled, &stops, run)?;
        scaling_failures = check_scaling(scaling, &seen, &stops.take());
    }
    let (mut state, mut failures) = check(
        &engine,
        graph,
        seen,
        &ontology,
        Expected {
            tests: &suite.tests,
            rows: &suite.rows,
            graph: &suite.graph,
            skipped: &suite.skipped,
            limited: &suite.limited,
        },
    );
    failures.extend(scaling_failures);
    let dir = tempfile::tempdir().expect("session directory");
    let saved = dir.path().join("session");
    for step in &suite.steps {
        if step.snapshot {
            state.save(&saved, &engine).expect("save session");
            engine = build();
            state = Session::open(&saved, &engine).expect("open session");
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
        let graph = driver::index(&engine, state, &changes, &driver::content_print, run)?;
        let (next, step_failures) = check(
            &engine,
            graph,
            stops.take(),
            &ontology,
            Expected {
                tests: &step.tests,
                rows: &step.rows,
                graph: &step.graph,
                skipped: &[],
                limited: &[],
            },
        );
        state = next;
        failures.extend(step_failures);
    }
    report(&suite, &failures);
    Ok(())
}

struct Indexed {
    repo: tempfile::TempDir,
    engine: Engine,
    graph: (Session, Report),
    build: Box<dyn Fn() -> Engine>,
}

impl Indexed {
    fn new(suite: &TestSuite, stops: &Arc<Stops>, run: &Meter) -> Result<Self, Error> {
        let repo = tempfile::tempdir().expect("temp repository");
        let paths: Vec<String> = write_suite_files(suite, repo.path())
            .into_iter()
            .map(|(path, _)| path)
            .collect();
        let lang_id = detect_lang(suite, &paths);
        let members: Vec<&'static str> = lang_id
            .group_members()
            .into_iter()
            .map(Language::name)
            .collect();
        let limits = suite_limits(suite);
        let observer = stops.clone();
        let build: Box<dyn Fn() -> Engine> = Box::new(move || {
            code_graph_incremental::engine(&members)
                .config(limits.clone())
                .observer(observer.clone())
                .build()
                .expect("rules compile")
        });
        let engine = build();
        let repository = Arc::new(
            orbit_utils::vfs::Vfs::load(
                orbit_utils::vfs::sources::Directory(repo.path()),
                FixturePolicy,
                Default::default(),
                Default::default(),
            )
            .expect("load fixtures"),
        );
        let graph = driver::index(
            &engine,
            Session::default(),
            &repository,
            &driver::content_print,
            run,
        )?;
        Ok(Self {
            repo,
            engine,
            graph,
            build,
        })
    }
}

fn scaling_totals(
    scaling: &Scaling,
    (_, counters, requeued): &(Vec<Stop>, Counters, u64),
) -> Vec<u64> {
    scaling
        .counters
        .iter()
        .map(|name| {
            let entries = counters
                .entries
                .iter()
                .filter(|((_, phase, _), _)| scaling.phase.as_ref().is_none_or(|p| p == phase))
                .map(|(_, counts)| counts);
            match name.as_str() {
                "calls" => entries.map(|c| c.calls).sum(),
                "hits" => entries.map(|c| c.hits).sum(),
                "misses" => entries.map(|c| c.misses).sum(),
                "cycles" => entries.map(|c| c.cycles).sum(),
                "requeued" => *requeued,
                other => panic!("unknown scaling counter {other:?}"),
            }
        })
        .collect()
}

fn check_scaling(
    scaling: &Scaling,
    at_n: &(Vec<Stop>, Counters, u64),
    at_2n: &(Vec<Stop>, Counters, u64),
) -> Vec<Failure> {
    let measured: Vec<(&String, u64, u64, f64)> = scaling
        .counters
        .iter()
        .zip(scaling_totals(scaling, at_n))
        .zip(scaling_totals(scaling, at_2n))
        .map(|((name, a), b)| (name, a, b, b as f64 / a.max(1) as f64))
        .collect();
    let report = measured
        .iter()
        .map(|(name, a, b, ratio)| format!("{name} {a} -> {b} ({ratio:.2}x)"))
        .collect::<Vec<_>>()
        .join(", ");
    let over = measured.iter().any(|m| m.3 > scaling.max_ratio);
    let test = format!("scaling n={} to {}", scaling.n, 2 * scaling.n);
    eprintln!("  [SCALING] {report}, max {:.2}x", scaling.max_ratio);
    match (scaling.expect == Expect::Fail, over) {
        (false, true) => vec![failure(
            test,
            format!("{report}, expected at most {:.2}x", scaling.max_ratio),
        )],
        (true, false) => vec![failure(
            test,
            format!(
                "{report}: now within {:.2}x, remove expect: fail",
                scaling.max_ratio
            ),
        )],
        (true, true) => {
            eprintln!(
                "  [XFAIL] {test}: {}",
                scaling.reason.as_deref().unwrap_or_default()
            );
            Vec::new()
        }
        (false, false) => Vec::new(),
    }
}

struct Expected<'a> {
    tests: &'a [TestCase],
    rows: &'a BTreeMap<String, Vec<RowsCheck>>,
    graph: &'a GraphCheck,
    skipped: &'a [SkippedFile],
    limited: &'a [SkippedFile],
}

fn check(
    engine: &Engine,
    (state, report): (Session, Report),
    (stops, counters, _): (Vec<Stop>, Counters, u64),
    ontology: &Arc<Ontology>,
    expected: Expected<'_>,
) -> (Session, Vec<Failure>) {
    let Expected {
        tests,
        rows,
        graph,
        skipped,
        limited,
    } = expected;
    let files = |fatal: bool| {
        (stops.iter().filter(|s| s.fatal == fatal))
            .map(|s| (s.name.as_str(), s.label.as_ref()))
            .collect()
    };
    assert_files("skipped", files(true), skipped);
    assert_files("limited", files(false), limited);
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
    failures.extend(check_graph(engine, &state, &counters, graph));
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
        scaling: None,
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
    state: &Session,
    counters: &Counters,
    graph: &GraphCheck,
) -> Vec<Failure> {
    let vocab = engine.vocab();
    let label = |c: tree_vm::Node| {
        let sym = c
            .child_sym(vocab.known_kind("__defname"))
            .or(c.child_sym(vocab.known_kind("__name")))
            .or(c.sym_opt())
            .unwrap_or(0);
        vocab.text(sym).to_string()
    };
    let mut failures = Vec::new();
    for (kind, want) in &graph.edges {
        let Some(edge_kind) = vocab.edge_kind(kind) else {
            failures.push(failure(format!("edges {kind}"), "no such edge kind".into()));
            continue;
        };
        let mut found: Vec<(String, String)> = state
            .links()
            .filter(|link| link.kind == edge_kind)
            .map(|link| (label(link.from), label(link.to)))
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
        let k = vocab.known_kind(kind);
        let nodes: Vec<_> = state
            .nodes()
            .flat_map(|root| root.descendants())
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
        let total = counters.get(check.tree.as_deref(), &check.phase, &check.sum);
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
                    let want = check.equals.clone().map(|mut want| {
                        want.sort();
                        want
                    });
                    if let Some(want) = want.filter(|want| *want != found) {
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

fn assert_files(kind: &str, mut found: Vec<(&str, &str)>, expected: &[SkippedFile]) {
    let mut expected: Vec<&SkippedFile> = expected.iter().collect();
    expected.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    found.sort_unstable();
    found.dedup();
    let matched = found.len() == expected.len()
        && found.iter().zip(&expected).all(|((path, label), file)| {
            *path == file.path && file.label.as_deref().is_none_or(|want| want == *label)
        });
    assert!(
        matched,
        "files the budgets {kind}: {found:?}, expected {expected:?}"
    );
}
