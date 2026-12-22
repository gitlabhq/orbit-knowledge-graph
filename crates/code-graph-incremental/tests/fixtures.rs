use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Instant;

use code_graph_incremental::backend::tables::{self, ExportConfig, Scope, Tables};
use code_graph_incremental::frontend::{Content, Input, sync};
use code_graph_incremental::language::Language;
use code_graph_incremental::profile::ProfileWriter;
use code_graph_incremental::{Envelope, Fingerprint, Scalar, Session};
use integration_tests_codegraph::assertions::{FixtureFile, Severity, TestSuite};
use integration_tests_codegraph::{create_test_db, run_suite};
use ontology::Ontology;
use rayon::prelude::*;
use tree_vm_next::vm::run::run_pipeline;
use tree_vm_next::{Config, Event, Signals};

static ONTOLOGY: LazyLock<Arc<Ontology>> =
    LazyLock::new(|| Arc::new(Ontology::load_embedded().expect("ontology")));
static TABLES: LazyLock<Tables> =
    LazyLock::new(|| Tables::load(&ONTOLOGY, &ExportConfig::default()).expect("tables"));
static PROFILE: OnceLock<Option<ProfileWriter>> = OnceLock::new();

fn profile() -> Option<&'static ProfileWriter> {
    PROFILE
        .get_or_init(|| {
            std::env::var_os("FIXTURE_PROFILE")
                .map(|d| ProfileWriter::create(Path::new(&d)).expect("profile dir"))
        })
        .as_ref()
}

fn detect_lang(suite: &TestSuite, paths: &[String]) -> Option<Language> {
    if let Some(p) = suite.pipeline.as_deref().filter(|p| *p != "generic") {
        return Language::from_alias(p).or_else(|| Language::named(p));
    }
    paths.iter().find_map(|p| Language::from_path(p))
}

fn fixture_bytes(f: &FixtureFile) -> Vec<u8> {
    f.content.clone()
}

fn collect_suites(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok().map(|e| e.path())).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            collect_suites(&p, out);
        } else if p.extension().is_some_and(|e| e == "yaml" || e == "yml") {
            out.push(p);
        }
    }
}

fn make_inputs(files: &BTreeMap<String, Vec<u8>>) -> Vec<Input<'_>> {
    files
        .iter()
        .map(|(path, bytes)| {
            let content = if path.ends_with(".png") || path.ends_with(".min.js") {
                Content::Skipped("skip_excluded_extension")
            } else if bytes.contains(&0) {
                Content::Skipped("skip_binary")
            } else {
                Content::Bytes(bytes)
            };
            Input {
                name: path,
                grammar: None,
                print: Fingerprint::of(bytes),
                bytes: bytes.len() as u64,
                content,
            }
        })
        .collect()
}

fn run_one_suite(path: &Path) -> Result<(), String> {
    let yaml = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    if yaml.contains("\nscaling:") || yaml.starts_with("scaling:") {
        return Ok(());
    }
    let suite: TestSuite = orbit_utils::yaml::from_str(&yaml).map_err(|e| format!("yaml: {e}"))?;
    if suite.scaling.is_some()
        || suite.fixture_tree.is_some()
        || suite.limits.is_some()
        || !suite.budgets.is_empty()
        || !suite.skipped.is_empty()
        || !suite.limited.is_empty()
    {
        return Ok(());
    }
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for f in &suite.fixtures {
        if !f.path.starts_with("..") && !f.path.contains("/../") {
            files.insert(f.path.clone(), fixture_bytes(f));
        }
    }
    let paths: Vec<String> = files.keys().cloned().collect();
    let Some(lang_id) = detect_lang(&suite, &paths) else {
        return Ok(());
    };
    let members: Vec<&'static str> = lang_id
        .group_members()
        .into_iter()
        .map(Language::name)
        .collect();
    let compiled = code_graph_incremental::plan().map_err(|e| format!("plan: {e}"))?;
    let max_depth = suite.max_tree_depth.unwrap_or(0);
    let mut session = compiled.new_session(Config::default());

    let run_step =
        |session: &mut Session, inputs: &[Input<'_>], label: &str| -> Result<(), String> {
            let prof = profile();
            let t0 = prof.map(|_| Instant::now());
            sync(
                session,
                compiled,
                &members,
                inputs,
                &|_| None,
                code_graph_incremental::frontend::SyncLimits {
                    max_tree_depth: max_depth,
                    ..Default::default()
                },
                &|| false,
            )
            .map_err(|e| format!("{label}: {e}"))?;
            if let (Some(p), Some(t)) = (prof, t0) {
                p.write_stage(
                    Some(&suite.name),
                    "sync",
                    t.elapsed().as_nanos() as u64,
                    inputs.len(),
                    0,
                );
            }
            let (signals, rx) = if prof.is_some() {
                Signals::profiling()
            } else {
                Signals::channel()
            };
            let t1 = prof.map(|_| Instant::now());
            run_pipeline(&compiled.plan, session, &signals);
            drop(signals);
            let halted = if let Some(p) = prof {
                let ns = t1.expect("t1").elapsed().as_nanos() as u64;
                p.write_stage(Some(&suite.name), "run_phases", ns, inputs.len(), 0);
                let s = p.drain(&suite.name, rx);
                p.write_memory(&suite.name, &session.memory_snapshot());
                !s.aborted && s.completed_phase == compiled.plan.program.phases.len()
            } else {
                rx.iter().any(|ev| {
                    matches!(
                        ev,
                        Event::Halted {
                            completed_phase,
                            aborted: false,
                        } if completed_phase == compiled.plan.program.phases.len()
                    )
                })
            };
            if !halted {
                return Err(format!("{label}: pipeline did not halt cleanly"));
            }
            Ok(())
        };

    let check_step = |session: &Session,
                      tests: &[integration_tests_codegraph::assertions::TestCase]|
     -> Result<(), String> {
        if tests.is_empty() {
            return Ok(());
        }
        let envelope = Envelope::new([
            ("project_id", Scalar::Int(1)),
            ("branch", Scalar::Str("main")),
            ("commit_sha", Scalar::Str("test")),
        ]);
        let tables = tables::export(session, &TABLES, &envelope, &Scope::all())
            .map_err(|e| format!("export: {e}"))?;
        let db = create_test_db().map_err(|e| format!("db: {e}"))?;
        for (name, batch) in tables {
            db.insert_batch(&name, &batch)
                .map_err(|e| format!("insert {name}: {e}"))?;
        }
        let s = TestSuite {
            name: suite.name.clone(),
            pipeline: None,
            fixtures: Vec::new(),
            tests: tests.to_vec(),
            rows: Default::default(),
            graph: Default::default(),
            steps: Vec::new(),
            scaling: None,
            limits: None,
            max_tree_depth: None,
            budgets: Default::default(),
            skipped: Vec::new(),
            limited: Vec::new(),
            fixture_tree: None,
            trace: false,
            dedupe_repeated_edges: false,
        };
        let failures: Vec<_> = run_suite(&s, &db, &ONTOLOGY, true)
            .into_iter()
            .filter(|f| f.severity != Severity::Warning)
            .collect();
        if failures.is_empty() {
            Ok(())
        } else {
            let msgs: Vec<String> = failures
                .iter()
                .map(|f| format!("{}: {}", f.test, f.message))
                .collect();
            Err(msgs.join(" | "))
        }
    };

    let inputs = make_inputs(&files);
    run_step(&mut session, &inputs, "run")?;
    check_step(&session, &suite.tests)?;

    for (si, step) in suite.steps.iter().enumerate() {
        for r in &step.remove {
            files.remove(r);
        }
        for f in step.add.iter().chain(&step.modify) {
            files.insert(f.path.clone(), fixture_bytes(f));
        }
        let inputs = make_inputs(&files);
        run_step(&mut session, &inputs, &format!("step {si} run"))?;
        check_step(&session, &step.tests).map_err(|e| format!("step {si}: {e}"))?;
    }
    Ok(())
}

#[test]
fn run_all_incremental_fixtures() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../integration-tests-codegraph/fixtures_incremental");
    let filter = std::env::var("FIXTURE_FILTER").ok();
    let mut suites = Vec::new();
    collect_suites(&root, &mut suites);
    if let Some(ref pat) = filter {
        suites.retain(|p| p.to_string_lossy().contains(pat.as_str()));
    }
    let t_all = Instant::now();
    let results: Vec<(String, f64, Result<(), String>)> = suites
        .par_iter()
        .map(|p| {
            let rel = p.strip_prefix(&root).unwrap_or(p).display().to_string();
            let t0 = Instant::now();
            let res = std::panic::catch_unwind(|| run_one_suite(p))
                .unwrap_or_else(|_| Err("PANIC".to_owned()));
            let ms = t0.elapsed().as_secs_f64() * 1e3;
            (rel, ms, res)
        })
        .collect();
    if let Some(p) = profile() {
        p.flush().expect("flush fixture profile");
    }
    let mut by_time: Vec<(&str, f64)> =
        results.iter().map(|(n, ms, _)| (n.as_str(), *ms)).collect();
    by_time.sort_by(|a, b| b.1.total_cmp(&a.1));
    eprintln!(
        "\n=== TIMINGS ({} suites in {:.2}s wall) ===",
        results.len(),
        t_all.elapsed().as_secs_f64()
    );
    eprintln!("Slowest 15:");
    for (n, ms) in by_time.iter().take(15) {
        eprintln!("  {ms:8.1}ms  {n}");
    }
    let passed = results.iter().filter(|(_, _, r)| r.is_ok()).count();
    let failed: Vec<_> = results
        .iter()
        .filter_map(|(n, _, r)| r.as_ref().err().map(|e| (n, e)))
        .collect();
    eprintln!(
        "=== RESULT: {passed}/{} passed, {} failed ===",
        results.len(),
        failed.len()
    );
    if !failed.is_empty() {
        let mut msg = format!(
            "{passed}/{} suites passed, {} failed:\n",
            results.len(),
            failed.len()
        );
        for (n, e) in &failed {
            msg.push_str(&format!("  FAIL {n}: {e}\n"));
        }
        panic!("{msg}");
    }
}
