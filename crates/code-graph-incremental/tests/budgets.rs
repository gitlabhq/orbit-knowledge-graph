use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use code_graph_incremental::engine::{PipelineSource, Registration, register};
use code_graph_incremental::language::SupportLang;
use code_graph_incremental::modules::core::Core;
use code_graph_incremental::{Engine, Killed, Limits, Sentinel, driver, frontend};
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

const BUDGET_MS: u64 = 20;

fn sleeps_always() -> Sentinel {
    Sentinel::new("run", "", u64::MAX).with_cancellation(Arc::new(|| {
        std::thread::sleep(Duration::from_millis(BUDGET_MS / 4));
        false
    }))
}

#[test]
fn per_file_budgets_count_thread_cpu_time_not_time_asleep() {
    let repo = tempfile::tempdir().unwrap();
    write_all(repo.path(), &[("main.py", MAIN), ("utils.py", UTILS)]);
    let engine = Engine::family(SupportLang::Python)
        .limits(Limits {
            file_parse_ms: BUDGET_MS,
            file_rewrite_ms: BUDGET_MS,
            file_link_ms: BUDGET_MS,
            ..Limits::UNLIMITED
        })
        .build()
        .unwrap();

    let (_, report) = driver::index(&engine, &common::walk(repo.path()), &sleeps_always()).unwrap();

    assert_eq!(skipped(&report.skipped), Vec::<(&str, &str)>::new());
}

const TINY_MS: u64 = 5;
const MARGIN: Duration = Duration::from_millis(100);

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

/// A phase's per-file budget in `Limits`.
type Budget = fn(&mut Limits) -> &mut u64;

/// Each degenerate file, at three times its fixture size, runs past a tiny
/// rewrite budget, and some at fixture size past a tiny link budget; every
/// kill lands within `MARGIN` of thread CPU time. A loop that stops checking
/// the budget overshoots the margin on the larger inputs.
#[test]
fn degenerate_files_are_killed_soon_after_their_budget() {
    let phases: [(&str, usize, Budget); 2] = [
        ("rewrite", 3, |l| &mut l.file_rewrite_ms),
        ("link", 1, |l| &mut l.file_link_ms),
    ];
    for lang in [
        SupportLang::Python,
        SupportLang::Go,
        SupportLang::JavaScript,
    ] {
        for (label, scale, budget) in phases {
            let repo = tempfile::tempdir().unwrap();
            let files = degenerate(lang, scale);
            for (path, content) in &files {
                std::fs::write(repo.path().join(path), content).unwrap();
            }
            let vfs = common::walk(repo.path());
            let mut limits = Limits::UNLIMITED;
            *budget(&mut limits) = TINY_MS;
            let engine = Engine::family(lang).limits(limits).build().unwrap();

            let (_, report) = driver::index(&engine, &vfs, &Sentinel::disabled()).unwrap();

            for k in &report.skipped {
                assert_eq!(k.label, label, "{lang:?} {k}");
                assert!(k.elapsed < MARGIN, "{lang:?} {k}");
            }
            let killed = |path: &str| report.skipped.iter().any(|k| k.path.ends_with(path));
            let sources = files
                .iter()
                .map(|(p, _)| *p)
                .filter(|p| !p.ends_with(".mod"));
            match label {
                "rewrite" => sources.for_each(|p| assert!(killed(p), "{lang:?} {p} ran on")),
                _ => assert!(
                    !report.skipped.is_empty(),
                    "{lang:?} nothing ran past {label}"
                ),
            }
        }
    }
}

const PRODUCT_PIPELINE: &str = "
scopes: []
edges: [calls]
tree_sets: { files: per_file }
kinds: [__name, __source_file, __root, __dir, __file, __field, __str, __num, __bool, __obj, __arr, __anchor, __link, __region]
modules:
  tree:
    kinds: { source_file: __source_file, root: __root, dir: __dir, file: __file, field: __field, str: __str, num: __num, bool: __bool, obj: __obj, arr: __arr, anchor: __anchor, link: __link, region: __region }
phases:
  - { name: mark, walks: [files] }
  - { name: product, walks: [files], budget: { label: link, tree: file_link_ms } }
";

const PRODUCT_RULES: &str = "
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

static CORE: &[Registration] = &[register::<Core>()];

/// One native call iterates a value-set product: `edge` over the ~1,000
/// ancestors of a name under 1,000 nested arrays, times the same set. The
/// sets cost one call each to build, so only the checks inside value-set
/// iteration stop the product; without them it emits a million edges and
/// finishes unkilled.
#[test]
fn a_native_set_product_is_killed_soon_after_its_budget() {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .stack_size(driver::WORKER_STACK_BYTES)
        .build()
        .unwrap();
    let report = pool.install(|| {
        let engine = Engine::builder()
            .pipeline(PipelineSource {
                pipeline: PRODUCT_PIPELINE,
                rules: &[],
                libs: &[],
            })
            .frontend(
                frontend::for_language(SupportLang::JavaScript),
                Some(PRODUCT_RULES),
            )
            .modules(CORE)
            .limits(Limits {
                file_link_ms: TINY_MS,
                ..Limits::UNLIMITED
            })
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
    assert!(killed.elapsed < MARGIN, "{killed}");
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
