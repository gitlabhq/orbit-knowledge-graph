use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use code_graph_incremental::language::SupportLang;
use code_graph_incremental::{driver, frontend};
use rule_engine::PipelineSource;
use rule_engine::modules::core::Core;
use rule_engine::sentinel::CHECK_EVERY;
use rule_engine::sentinel::{Budget, Kill, Killed, Sentinel};
use rule_engine::{Config, Engine};
mod common;

const MAIN: &str = "\
from utils import helper

class Greeter:
    def greet(self, name):
        return helper(name)
";

const UTILS: &str = "\
def helper(x):
    return x

class Store:
    pass
";

const BUDGET_MS: u64 = 1_000;

fn sleeps_past_budget() -> Sentinel {
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    Sentinel::disabled().with_cancellation(Arc::new(move || {
        if calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 3 {
            std::thread::sleep(Duration::from_millis(BUDGET_MS + 100));
        }
        false
    }))
}

#[test]
fn per_file_budgets_count_thread_cpu_time_not_time_asleep() {
    let repo = tempfile::tempdir().unwrap();
    write_all(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine = code_graph_incremental::language::engine(SupportLang::Python)
        .config(
            Config::UNLIMITED
                .with("file_parse_ms", BUDGET_MS)
                .with("file_rewrite_ms", BUDGET_MS)
                .with("file_link_ms", BUDGET_MS),
        )
        .build()
        .unwrap();

    let (_, report) =
        driver::index(&engine, &common::walk(repo.path()), &sleeps_past_budget()).unwrap();

    assert_eq!(skipped(&report.skipped), Vec::<(&str, &str)>::new());
}

const TINY_STEPS: u64 = 10_000;

/// A step kill lands at the first check past the budget.
fn assert_killed_on_time(k: &Killed) {
    let Kill::Timeout {
        spent: Budget::Steps(spent),
        budget: Budget::Steps(TINY_STEPS),
    } = k.kill
    else {
        panic!("{k}");
    };
    assert!(
        spent > TINY_STEPS && spent <= TINY_STEPS + u64::from(CHECK_EVERY),
        "{k}"
    );
}

fn repeat(n: usize, text: &str) -> String {
    (0..n)
        .map(|i| text.replace("{i}", &i.to_string()))
        .collect()
}

/// The degenerate fixtures' generated files, `scale` times their size.
fn degenerate(lang: SupportLang, scale: usize) -> Vec<(&'static str, String)> {
    match lang {
        SupportLang::Python => vec![
            (
                "table.py",
                format!(
                    "TABLE = {{\n{}}}\n\ndef lookup(key):\n    return TABLE[key]\n",
                    repeat(20_000 * scale, "    'k{i}': {i},\n")
                ),
            ),
            (
                "long_line.py",
                format!(
                    "from table import lookup\n\ndef total():\n    return 0{}\n",
                    repeat(20_000 * scale, " + lookup('k{i}')")
                ),
            ),
            (
                "dispatch.py",
                format!(
                    "from table import lookup\n\n{}def dispatch(n):\n{}    return None\n",
                    repeat(
                        2_000 * scale,
                        "def handler_{i}():\n    return lookup('k{i}')\n\n"
                    ),
                    repeat(
                        2_000 * scale,
                        "    if n == {i}:\n        return handler_{i}()\n"
                    )
                ),
            ),
        ],
        SupportLang::Go => vec![
            ("go.mod", "module example.com/m\n".to_string()),
            (
                "handlers.go",
                format!(
                    "package gen\n\n{}\nfunc Dispatch(n int) int {{\n\tswitch n {{\n{}\t}}\n\treturn -1\n}}\n",
                    repeat(3_000 * scale, "func handle{i}() int { return {i} }\n"),
                    repeat(3_000 * scale, "\tcase {i}:\n\t\treturn handle{i}()\n")
                ),
            ),
            (
                "table.go",
                format!(
                    "package gen\n\nvar Table = []int{{{}}}\n\nfunc Lookup(i int) int {{ return Table[i] }}\n",
                    repeat(50_000 * scale, "{i}, ")
                ),
            ),
        ],
        SupportLang::JavaScript => vec![
            (
                "bundle.js",
                format!(
                    "function main(x){{return f0(x)}}{}",
                    repeat(
                        4_000 * scale,
                        "function f{i}(a){return g{i}(a)}function g{i}(b){return b+{i}}"
                    )
                ),
            ),
            (
                "table.js",
                format!(
                    "export const TABLE = [{}];\nexport function lookup(i) {{ return TABLE[i]; }}\n",
                    repeat(50_000 * scale, "{i}, ")
                ),
            ),
            (
                "nested.js",
                format!(
                    "export const deep = {}{};\nexport function after() {{ return 1; }}\n",
                    repeat(3_000 * scale, "["),
                    repeat(3_000 * scale, "]")
                ),
            ),
        ],
        _ => unreachable!(),
    }
}

/// Each degenerate file runs past a small rewrite step budget, and some past
/// a small link step budget; every kill lands within one check of the
/// budget, and the same input kills the same files at the same step.
#[test]
fn degenerate_files_are_killed_at_their_step_budget() {
    let phases = [("rewrite", "file_rewrite_ms"), ("link", "file_link_ms")];
    for lang in [
        SupportLang::Python,
        SupportLang::Go,
        SupportLang::JavaScript,
    ] {
        for (label, budget) in phases {
            let repo = tempfile::tempdir().unwrap();
            let files = degenerate(lang, 1);
            for (path, content) in &files {
                std::fs::write(repo.path().join(path), content).unwrap();
            }
            let vfs = common::walk(repo.path());
            let limits = Config::UNLIMITED.with_steps(budget, TINY_STEPS);
            let engine = code_graph_incremental::language::engine(lang)
                .config(limits)
                .build()
                .unwrap();
            let index = || {
                let (_, report) = driver::index(&engine, &vfs, &Sentinel::disabled()).unwrap();
                let mut skipped = report.skipped;
                skipped.sort_by(|a, b| a.path.cmp(&b.path));
                skipped
            };

            let skipped = index();

            assert_eq!(skipped, index(), "{lang:?} {label}");
            for k in &skipped {
                assert_eq!(k.label, label, "{lang:?} {k}");
                assert_killed_on_time(k);
            }
            let killed = |path: &str| skipped.iter().any(|k| k.path.ends_with(path));
            let sources = files
                .iter()
                .map(|(p, _)| *p)
                .filter(|p| !p.ends_with(".mod"));
            match label {
                "rewrite" => sources.for_each(|p| assert!(killed(p), "{lang:?} {p} ran on")),
                _ => assert!(!skipped.is_empty(), "{lang:?} nothing ran past {label}"),
            }
        }
    }
}

#[test]
fn a_time_budget_kills_with_its_label() {
    let repo = tempfile::tempdir().unwrap();
    let files = degenerate(SupportLang::Python, 1);
    write_all(repo.path(), &[("table.py", &files[0].1)]);
    let limits = Config::UNLIMITED.with("file_rewrite_ms", 0);
    let engine = code_graph_incremental::language::engine(SupportLang::Python)
        .config(limits)
        .build()
        .unwrap();

    let (_, report) =
        driver::index(&engine, &common::walk(repo.path()), &Sentinel::disabled()).unwrap();

    assert_eq!(skipped(&report.skipped), [("rewrite", "table.py")]);
    assert!(matches!(
        report.skipped[0].kill,
        Kill::Timeout {
            budget: Budget::Millis(0),
            ..
        }
    ));
}

const PRODUCT_PIPELINE: &str = "
scopes: []
edges: [calls]
tree_sets: { files: per_file }
kinds: [__name, __source_file, __root, __dir, __file, __field, __str, __num, __bool, __obj, __arr, __anchor, __link, __mount]
modules:
  core:
    kinds: { mount: __mount }
phases:
  - { name: mark, walks: [files] }
  - { name: product, walks: [files], budget: { label: link, tree: file_link_ms } }
layers: [languages]
";

const PRODUCT_RULES: &str = "
module:
  name: javascript
  layer: languages
  applies: { language: javascript }
stages:
  mark:
    - stage: mark
      rewrite:
        - '(identifier)': '(__name @$ROOT)'
        - '(array $$$C)': '(__arr $$$C)'
  product:
    product:
      - '(__name)':
          calls: { from: 'ancestors($ROOT)', to: 'ancestors($ROOT)' }
";

/// One native call iterates a value-set product: `edge` over the ~1,000
/// ancestors of a name under 1,000 nested arrays, times the same set. The
/// sets cost one call each to build, so only the checks inside value-set
/// iteration stop the product; without them it emits a million edges and
/// finishes unkilled.
#[test]
fn a_native_set_product_is_killed_at_its_step_budget() {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .stack_size(driver::WORKER_STACK_BYTES)
        .build()
        .unwrap();
    let report = pool.install(|| {
        let engine = Engine::builder()
            .rules(PipelineSource {
                pipeline: PRODUCT_PIPELINE,
                modules: &[("javascript.yaml", PRODUCT_RULES)],
            })
            .source(
                frontend::for_language(SupportLang::JavaScript),
                Some("javascript"),
            )
            .module::<Core>()
            .config(Config::UNLIMITED.with_steps("file_link_ms", TINY_STEPS))
            .build()
            .unwrap();
        let repo = tempfile::tempdir().unwrap();
        let depth = 1_000;
        let source = format!("x = {}y{};\n", "[".repeat(depth), "]".repeat(depth));
        std::fs::write(repo.path().join("deep.js"), source).unwrap();
        driver::index(&engine, &common::walk(repo.path()), &Sentinel::disabled())
            .unwrap()
            .1
    });
    let [killed] = report.skipped.as_slice() else {
        panic!("one kill expected: {:?}", report.skipped);
    };
    assert_eq!(killed.label, "link", "{killed}");
    assert_killed_on_time(killed);
}

fn write_all(root: &Path, files: &[(&str, &str)]) {
    for (path, content) in files {
        std::fs::write(root.join(path), content).unwrap();
    }
}

fn skipped(killed: &[Killed]) -> Vec<(&str, &str)> {
    let mut found: Vec<_> = killed
        .iter()
        .map(|k| (k.label.as_ref(), k.path.as_str()))
        .collect();
    found.sort();
    found
}
