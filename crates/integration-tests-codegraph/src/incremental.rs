use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

use code_graph_incremental::backend::tables::{self, ExportConfig, Scope, Tables};
use code_graph_incremental::frontend::{Content, Input, sync};
use code_graph_incremental::language::Language;
use code_graph_incremental::{Envelope, Error, Fingerprint, Scalar, Session};
use ontology::Ontology;
use tree_vm_next::vm::run::run_pipeline;
use tree_vm_next::{Config, Signals};

use super::assertions::{FixtureFile, Severity, TestSuite};
use super::validator::{create_test_db, load_suite, run_suite};

static ONTOLOGY: LazyLock<Arc<Ontology>> =
    LazyLock::new(|| Arc::new(Ontology::load_embedded().expect("embedded ontology")));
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

pub fn run_incremental_suite(yaml: &str) {
    check_incremental_suite(yaml).expect("incremental suite failed");
}

pub fn check_incremental_suite(yaml: &str) -> Result<(), Error> {
    if yaml.contains("\nscaling:") || yaml.starts_with("scaling:") {
        return Ok(());
    }
    let suite = load_suite(yaml);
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
    let Some(lang) = detect_lang(&suite, &paths) else {
        return Ok(());
    };
    let members: Vec<&'static str> = lang
        .group_members()
        .into_iter()
        .map(Language::name)
        .collect();
    let compiled = code_graph_incremental::plan()?;
    let max_depth = suite.max_tree_depth.unwrap_or(0);
    let mut session = compiled.new_session(Config::default());
    let envelope = Envelope::new([
        ("project_id", Scalar::Int(1)),
        ("branch", Scalar::Str("main")),
        ("commit_sha", Scalar::Str("test")),
        ("traversal_path", Scalar::Str("1/")),
        ("_version", Scalar::Int(0)),
        ("_deleted", Scalar::Bool(false)),
    ]);

    let run_and_check = |session: &mut Session,
                         files: &BTreeMap<String, Vec<u8>>,
                         tests: &[super::assertions::TestCase]|
     -> Result<(), Error> {
        let inputs = make_inputs(files);
        sync(
            session,
            compiled,
            &members,
            &inputs,
            &|_| None,
            code_graph_incremental::frontend::SyncLimits {
                max_tree_depth: max_depth,
                ..Default::default()
            },
            &|| false,
        )?;
        run_pipeline(&compiled.plan, session, &Signals::noop());
        if tests.is_empty() {
            return Ok(());
        }
        let batches = tables::export(session, &TABLES, &envelope, &Scope::all())?;
        let db = create_test_db().map_err(|e| Error::Load(format!("create_test_db: {e}")))?;
        for (name, batch) in batches {
            db.insert_batch(&name, &batch)
                .map_err(|e| Error::Load(format!("insert {name}: {e}")))?;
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
        let failed: Vec<String> = run_suite(&s, &db, &ONTOLOGY, true)
            .into_iter()
            .filter(|f| f.severity != Severity::Warning)
            .map(|f| format!("{}: {}", f.test, f.message))
            .collect();
        if !failed.is_empty() {
            return Err(Error::Load(format!(
                "suite {:?} failed:\n{}",
                suite.name,
                failed.join("\n")
            )));
        }
        Ok(())
    };

    run_and_check(&mut session, &files, &suite.tests)?;
    for step in &suite.steps {
        for removed in &step.remove {
            files.remove(removed);
        }
        for f in &step.add {
            files.insert(f.path.clone(), fixture_bytes(f));
        }
        for f in &step.modify {
            files.insert(f.path.clone(), fixture_bytes(f));
        }
        run_and_check(&mut session, &files, &step.tests)?;
    }
    Ok(())
}
