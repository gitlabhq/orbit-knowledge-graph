use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use cgi_next::builtins::host_builtins;
use cgi_next::frontend::{collect_yaml, failed_tree, languages, parse_with_depth};
use cgi_next::project::ProjectTree;
use cgi_next::sinks::VecSink;
use code_graph_incremental::backend::tables::{self, ExportConfig, Scope, Tables};
use code_graph_incremental::language::{self, Language};
use code_graph_incremental::{Envelope, Scalar};
use integration_tests_codegraph::assertions::{FixtureFile, Severity, TestSuite};
use integration_tests_codegraph::{create_test_db, run_suite};
use ontology::Ontology;
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use tree_vm_next::ir::NoopSink;
use tree_vm_next::load::{Plan, load_plan};
use tree_vm_next::run::run_pipeline;
use tree_vm_next::std::builtins;
use tree_vm_next::store::{Config, State};
use tree_vm_next::tree::NONE;
use tree_vm_next::val::intern;

static PLAN: LazyLock<Plan> = LazyLock::new(|| {
    let config_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../code-graph-incremental");
    let pipeline_yaml =
        std::fs::read_to_string(config_root.join("config/pipeline.yaml")).expect("pipeline");
    let mut modules = Vec::new();
    for sub in ["config/rules", "config/lib", "langs"] {
        collect_yaml(&config_root.join(sub), &mut modules);
    }
    let scopes: Vec<(String, Vec<String>)> = Language::all()
        .map(|l| {
            let sees = l
                .group_members()
                .into_iter()
                .map(|m| m.name().to_owned())
                .collect();
            (l.name().to_owned(), sees)
        })
        .collect();
    let mut natives = builtins();
    natives.extend(host_builtins());
    load_plan(&pipeline_yaml, &modules, &natives, &scopes).expect("load_plan")
});

static ONTOLOGY: LazyLock<Arc<Ontology>> =
    LazyLock::new(|| Arc::new(Ontology::load_embedded().expect("ontology")));
static TABLES: LazyLock<Tables> =
    LazyLock::new(|| Tables::load(&ONTOLOGY, &ExportConfig::default()).expect("tables"));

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
    let routing = language::routing(&members);
    let langs = languages();
    let plan = &*PLAN;

    let mut project = ProjectTree::default();
    let mut group_scopes: Vec<u32> = Vec::new();
    for &m in &members {
        if let Some(sc) = plan.scope_names.iter().position(|s| s == m) {
            group_scopes.push(sc as u32);
            let settings = |k: &str| plan.settings[sc].get(k).cloned().unwrap_or_default();
            let _ = project.load(&settings);
        }
    }

    let files_set = plan
        .sets
        .get("per_input")
        .copied()
        .unwrap_or_else(|| intern("files"));
    let project_set = plan
        .sets
        .get("whole")
        .copied()
        .unwrap_or_else(|| intern("project"));
    let fail_set = plan
        .sets
        .get("failures")
        .copied()
        .unwrap_or_else(|| intern("failures"));
    let max_depth = suite.max_tree_depth.unwrap_or(0);

    let mount = |host: u32, grammar: &str, name: &str, text: &str| {
        let host_name = &plan.scope_names[host as usize];
        let route = routing.routes.iter().find(|r| r.name == *host_name)?;
        let target_lang = Language::named(grammar).or_else(|| Language::from_alias(grammar))?;
        let lang = langs.iter().find(|l| l.scope == target_lang.name())?;
        if !route.embeds.iter().any(|e| e == lang.scope) {
            return None;
        }
        let scope = plan.scope_names.iter().position(|s| s == lang.scope)? as u32;
        let tree = parse_with_depth(lang, name, text.as_bytes().into(), max_depth)?;
        Some((tree, scope))
    };

    let mut state = State {
        bits: plan.bits.clone(),
        cfg: Config {
            budget_ms: 5_000,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut item_ids: FxHashMap<String, (u32, Vec<u8>)> = FxHashMap::default();
    let mut project_id: Option<u32> = None;

    let sync_files = |state: &mut State,
                      item_ids: &mut FxHashMap<String, (u32, Vec<u8>)>,
                      project_id: &mut Option<u32>,
                      files: &BTreeMap<String, Vec<u8>>| {
        let gone: Vec<String> = item_ids
            .keys()
            .filter(|p| !files.contains_key(*p))
            .cloned()
            .collect();
        for p in gone {
            if let Some((id, _)) = item_ids.remove(&p) {
                state.remove_tree(id);
            }
        }
        let mut proj_members: Vec<(&str, Option<&str>)> = Vec::new();
        for (p, bytes) in files {
            let skipped = p.ends_with(".png") || p.ends_with(".min.js") || bytes.contains(&0);
            let route = (routing.route)(p);
            if !skipped && project.accepts(p) {
                proj_members.push((p.as_str(), std::str::from_utf8(bytes).ok()));
            } else if route.is_some() && !skipped {
                proj_members.push((p.as_str(), None));
            }
            let Some(route_name) = route else {
                if item_ids.get(p).is_some_and(|(_, prev)| prev == bytes) {
                    continue;
                }
                let reason = if p.ends_with(".png") || p.ends_with(".min.js") {
                    "skip_excluded_extension"
                } else if bytes.contains(&0) {
                    "skip_binary"
                } else {
                    ""
                };
                let tree = failed_tree(p, reason, None);
                match item_ids.get(p).map(|&(id, _)| id) {
                    Some(id) => {
                        state.replace_tree(id, tree);
                        item_ids.insert(p.clone(), (id, bytes.clone()));
                    }
                    None => {
                        let id = state.add_tree(tree, fail_set, 0);
                        item_ids.insert(p.clone(), (id, bytes.clone()));
                    }
                }
                continue;
            };
            if item_ids.get(p).is_some_and(|(_, prev)| prev == bytes) {
                continue;
            }
            let Some(lang) = langs.iter().find(|l| l.scope == route_name) else {
                continue;
            };
            let scope = plan
                .scope_names
                .iter()
                .position(|s| s == route_name)
                .unwrap_or(0) as u32;
            let (tree, set, sc) = if skipped {
                let reason = if bytes.contains(&0) {
                    "skip_binary"
                } else {
                    "skip_excluded_extension"
                };
                (failed_tree(p, reason, Some(route_name)), fail_set, scope)
            } else {
                match parse_with_depth(lang, p, bytes.clone().into(), max_depth) {
                    Some(t) => (t, files_set, scope),
                    None => (
                        failed_tree(p, "skip_timeout_parse", Some(route_name)),
                        fail_set,
                        scope,
                    ),
                }
            };
            match item_ids.get(p).map(|&(id, _)| id) {
                Some(id) => {
                    state.replace_tree(id, tree);
                    item_ids.insert(p.clone(), (id, bytes.clone()));
                }
                None => {
                    let id = state.add_tree(tree, set, sc);
                    item_ids.insert(p.clone(), (id, bytes.clone()));
                }
            }
        }
        let mut proj_tree = project.tree(&proj_members);
        let host = group_scopes.first().copied().unwrap_or(0);
        for &s in group_scopes.iter().skip(1) {
            proj_tree.mounts.push((NONE, s));
        }
        match *project_id {
            Some(id) => state.replace_tree(id, proj_tree),
            None => *project_id = Some(state.add_tree(proj_tree, project_set, host)),
        }
    };

    let check_step = |bytes: Vec<u8>,
                      tests: &[integration_tests_codegraph::assertions::TestCase]|
     -> Result<(), String> {
        if tests.is_empty() {
            return Ok(());
        }
        let report = tree_vm::Report {
            output: vec![bytes.into_boxed_slice()],
        };
        let envelope = Envelope::new([
            ("project_id", Scalar::Int(1)),
            ("branch", Scalar::Str("main")),
            ("commit_sha", Scalar::Str("test")),
        ]);
        let tables = tables::export(&report, &TABLES, &envelope, &Scope::all())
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
        };
        let failures: Vec<_> = run_suite(&s, &db, &ONTOLOGY)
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

    sync_files(&mut state, &mut item_ids, &mut project_id, &files);
    let sink = VecSink::default();
    run_pipeline(plan, &mut state, &mount, &sink, &NoopSink);
    check_step(sink.0.into_inner().expect("out"), &suite.tests)?;

    for (si, step) in suite.steps.iter().enumerate() {
        for r in &step.remove {
            files.remove(r);
        }
        for f in step.add.iter().chain(&step.modify) {
            files.insert(f.path.clone(), fixture_bytes(f));
        }
        sync_files(&mut state, &mut item_ids, &mut project_id, &files);
        let sink = VecSink::default();
        run_pipeline(plan, &mut state, &mount, &sink, &NoopSink);
        check_step(sink.0.into_inner().expect("out"), &step.tests)
            .map_err(|e| format!("step {si}: {e}"))?;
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
    eprintln!("Fastest 10 (non-skipped, >0.1ms):");
    for (n, ms) in by_time.iter().rev().filter(|(_, ms)| *ms > 0.1).take(10) {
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
        for (n, e) in failed.iter().take(40) {
            msg.push_str(&format!("  FAIL {n}: {e}\n"));
        }
        panic!("{msg}");
    }
}
