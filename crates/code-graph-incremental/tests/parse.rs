use std::path::Path;

use code_graph_incremental::language::{self, Language};
use code_graph_incremental::{driver, frontend};
use orbit_utils::vfs::{Decision, Vfs};
use tree_vm::ext::TreeBuilder;
use tree_vm::{Config, Engine, Meter};
mod common;

fn write_all(root: &Path, files: &[(&str, &[u8])]) {
    for (path, content) in files {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
}

fn parse_repo(engine: &Engine, family: &str, root: &Path) -> Vec<TreeBuilder> {
    let repository = common::walk(root);
    let routing = language::routing(&language::members(family));
    driver::candidates(&repository, &routing, 0)
        .map(|file| {
            let source = String::from_utf8(repository.read(&file.path).unwrap().to_vec()).unwrap();
            frontend::parse(engine, &file.path, &source, &Meter::none())
                .unwrap()
                .0
        })
        .collect()
}

fn error_nodes(tree: &TreeBuilder, engine: &Engine) -> usize {
    let error = engine.vocab().known_kind("ERROR");
    tree.view()
        .descendants()
        .filter(|c| c.kind() == error)
        .count()
}

#[test]
fn unread_sources_and_manifests_remain_in_the_graph_and_report() {
    struct LazyFiles;
    impl orbit_utils::vfs::Pass for LazyFiles {
        type Tag = ();
        fn metadata(&self, _: &orbit_utils::vfs::File<'_, ()>) -> Decision<()> {
            Decision::KeepLazy(())
        }
    }
    let root = tempfile::tempdir().unwrap();
    write_all(
        root.path(),
        &[("main.ts", b"export const x = 1;"), ("package.json", b"{}")],
    );
    let repository = std::sync::Arc::new(
        orbit_utils::vfs::Vfs::load(
            orbit_utils::vfs::sources::Directory(root.path()),
            LazyFiles,
            Default::default(),
            Default::default(),
        )
        .unwrap(),
    );
    for path in ["main.ts", "package.json"] {
        std::fs::remove_file(root.path().join(path)).unwrap();
    }
    let engine =
        code_graph_incremental::engine(&code_graph_incremental::language::members("js_ts"))
            .config(Config::UNLIMITED)
            .build()
            .unwrap();
    let (state, report) = driver::index(
        &engine,
        tree_vm::Session::default(),
        &repository,
        &driver::content_print,
        &Meter::none(),
    )
    .unwrap();
    let unread: Vec<(&str, &str)> = (report.failures.iter())
        .map(|f| (f.name.as_str(), f.reason.as_str()))
        .collect();
    assert_eq!(
        unread,
        [
            ("main.ts", "fault_file_read"),
            ("package.json", "fault_file_read")
        ]
    );
    assert_eq!(driver::names(&state).count(), 2);
}

#[test]
fn every_configured_language_parses_when_classified_for_parsing() {
    for lang in Language::all() {
        let repo = tempfile::tempdir().unwrap();
        let path = format!("a.{}", lang.extensions()[0]);
        let source: &[u8] = match lang.name() {
            "markdown" => b"# x",
            "vue" => b"<script>x</script>",
            "graphql" => b"query x { id }",
            _ => b"x",
        };
        write_all(repo.path(), &[(&path, source)]);
        let engine = code_graph_incremental::engine(&code_graph_incremental::language::members(
            lang.group(),
        ))
        .config(Config::UNLIMITED)
        .build()
        .unwrap();

        let parsed = parse_repo(&engine, lang.group(), repo.path());

        let labels: Vec<_> = parsed.iter().map(|tree| tree.view().name()).collect();
        assert_eq!(labels, [path.as_str()], "{lang:?}");
        assert!(parsed[0].view().descendants().count() > 0, "{lang:?}");
    }
}

#[test]
fn tsx_inside_the_typescript_pipeline_gets_the_tsx_grammar() {
    let repo = tempfile::tempdir().unwrap();
    let jsx = b"export const App = () => <div className=\"a\">hi</div>;\n";
    write_all(
        repo.path(),
        &[("app.tsx", jsx), ("util.ts", b"export const n = 1;\n")],
    );
    let engine =
        code_graph_incremental::engine(&code_graph_incremental::language::members("js_ts"))
            .config(Config::UNLIMITED)
            .build()
            .unwrap();

    let parsed = parse_repo(&engine, "js_ts", repo.path());

    let mut labels: Vec<_> = parsed
        .iter()
        .map(|tree| tree.view().name().to_string())
        .collect();
    labels.sort();
    assert_eq!(labels, ["app.tsx", "util.ts"]);
    for tree in &parsed {
        assert_eq!(error_nodes(tree, &engine), 0, "{}", tree.view().name());
    }
}

#[test]
fn only_this_familys_files_are_parsed() {
    let repo = tempfile::tempdir().unwrap();
    write_all(
        repo.path(),
        &[
            ("src/main.py", b"def f(): pass\n"),
            ("src/main.go", b"package main\n"),
            ("README.md", b"# hi\n"),
            ("logo.png", b"\x89PNG\x00\x00"),
            ("data.json", b"{}"),
        ],
    );
    let engine =
        code_graph_incremental::engine(&code_graph_incremental::language::members("python"))
            .config(Config::UNLIMITED)
            .build()
            .unwrap();

    let parsed = parse_repo(&engine, "python", repo.path());

    let labels: Vec<_> = parsed.iter().map(|tree| tree.view().name()).collect();
    assert_eq!(labels, ["src/main.py"]);
}

#[test]
fn classify_agrees_with_walk() {
    let repo = tempfile::tempdir().unwrap();
    let files: [(&str, &[u8]); 5] = [
        ("src/main.rs", b"fn main() {}\n"),
        ("Cargo.toml", b"[package]\n"),
        ("README.md", b"# hi\n"),
        ("logo.png", b"\x89PNG\x00\x00"),
        ("dist/app.min.js", b"var a=1;"),
    ];
    write_all(repo.path(), &files);
    std::os::unix::fs::symlink("src/main.rs", repo.path().join("link.rs")).unwrap();

    let walked = common::walk(repo.path());
    let paths = walked.files().map(|e| e.path.to_string());
    let classified = common::load(orbit_utils::vfs::sources::Diff {
        root: repo.path(),
        paths: paths.collect(),
    });

    assert_eq!(walked.usage().files, files.len() + 1);
    assert_eq!(strip(walked), strip(classified));
}

fn strip(entries: std::sync::Arc<Vfs<()>>) -> Vec<(String, u64, Decision<()>)> {
    entries
        .files()
        .map(|e| (e.path.to_string(), e.size, e.decision()))
        .collect()
}

#[test]
fn a_family_parses_each_member_with_its_own_grammar() {
    let repo = tempfile::tempdir().unwrap();
    write_all(
        repo.path(),
        &[
            ("User.java", b"public class User { }\n"),
            ("Service.kt", b"class Service(val user: User)\n"),
            ("main.py", b"x = 1\n"),
        ],
    );
    let engine = code_graph_incremental::engine(&code_graph_incremental::language::members("jvm"))
        .config(Config::UNLIMITED)
        .build()
        .unwrap();
    for (path, read) in [
        ("A.java", true),
        ("Service.kt", true),
        ("B.scala", true),
        ("main.py", false),
    ] {
        let routing = language::routing(&language::members("jvm"));
        assert_eq!(routing.route(path).is_some(), read, "{path}");
    }

    let parsed = parse_repo(&engine, "jvm", repo.path());

    let mut labels: Vec<_> = parsed
        .iter()
        .map(|tree| tree.view().name().to_string())
        .collect();
    labels.sort();
    assert_eq!(labels, ["Service.kt", "User.java"]);
    for tree in &parsed {
        assert_eq!(error_nodes(tree, &engine), 0, "{}", tree.view().name());
    }
}

#[test]
fn container_build_files_are_recognized_by_name() {
    for path in [
        "Dockerfile",
        "Containerfile",
        "Dockerfile.dev",
        "svc/api/Containerfile.prod",
        "build/app.dockerfile",
        "dockerfile",
        "DOCKERFILE",
        "app.Dockerfile",
        "build.Containerfile",
        "Dockerfile.mri.release",
    ] {
        assert_eq!(
            Language::from_path(path),
            Language::named("dockerfile"),
            "{path}"
        );
    }
    for path in [
        "Dockerfile-notes.md",
        "MyDockerfile",
        "Dockerfile.md",
        "Dockerfile.tt",
        "Dockerfile.mri.erb",
        "Containerfile.template",
        "Dockerfile.wip.diff",
    ] {
        assert_ne!(
            Language::from_path(path),
            Language::named("dockerfile"),
            "{path}"
        );
    }
    assert_eq!(
        Language::from_path("Dockerfile.py"),
        Some(Language::named("python").unwrap())
    );
}
