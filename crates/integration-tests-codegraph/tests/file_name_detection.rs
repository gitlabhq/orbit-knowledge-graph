use code_graph::v2::config::{Language, detect_language_from_path};
use code_graph_incremental::language::Language as Incremental;

#[test]
fn both_engines_agree_which_file_names_are_dockerfiles() {
    let names = [
        "Dockerfile",
        "dockerfile",
        "DOCKERFILE",
        "Containerfile",
        "Dockerfile.dev",
        "svc/api/Containerfile.prod",
        "app.Dockerfile",
        "build.Containerfile",
        "x.dockerfile",
        "Dockerfile.mri.release",
        "Dockerfile.py",
        "Dockerfile.md",
        "Dockerfile.tt",
        "Dockerfile.mri.erb",
        "Dockerfile.wip.diff",
        "Containerfile.template",
        "Dockerfile.dockerignore",
        "Dockerfile.yml",
        "Dockerfile.json",
        "Dockerfile.lock",
        "Dockerfile-notes.md",
        "MyDockerfile",
        "README.md",
        "Makefile",
    ];
    for name in names {
        let incremental = Incremental::from_path(name) == Incremental::named("dockerfile");
        let v2 = detect_language_from_path(name) == Some(Language::Dockerfile);
        assert_eq!(incremental, v2, "{name}");
    }
}

#[test]
fn an_extension_only_one_engine_knows_follows_that_engines_table() {
    for (name, incremental, v2) in [
        ("Dockerfile.hs", false, true),
        ("Dockerfile.ml", false, true),
        ("Dockerfile.rake", true, false),
    ] {
        assert_eq!(
            Incremental::from_path(name) == Incremental::named("dockerfile"),
            incremental,
            "incremental {name}"
        );
        assert_eq!(
            detect_language_from_path(name) == Some(Language::Dockerfile),
            v2,
            "v2 {name}"
        );
    }
}

const DOCKERFILE_YAML: &str =
    include_str!("../../code-graph-incremental/langs/dockerfile/dockerfile.yaml");

fn capture(pattern: &str, text: &str) -> Vec<String> {
    let list = regex::Regex::new(pattern)
        .unwrap()
        .captures(text)
        .unwrap_or_else(|| panic!("{pattern} not found"));
    list[1]
        .split(['|', ','])
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
        .collect()
}

fn ignored_extensions(yaml: &str) -> Vec<String> {
    let mut lines = yaml.lines();
    let header = lines
        .find(|line| line.trim_start().starts_with("ignored_extensions:"))
        .expect("ignored_extensions not found");
    let indent = header.len() - header.trim_start().len();
    lines
        .take_while(|line| {
            let trimmed = line.trim_start();
            let line_indent = line.len() - trimmed.len();
            trimmed.is_empty()
                || line_indent > indent
                || (line_indent == indent && trimmed.starts_with("- "))
        })
        .filter_map(|line| line.trim_start().strip_prefix("- "))
        .map(|item| item.trim().to_string())
        .collect()
}

#[test]
fn every_copy_of_the_ignored_extensions_agrees() {
    let table = ignored_extensions(DOCKERFILE_YAML);
    let file_language_regex = capture(r"\^\(\.\*\)\\\.\(([a-z0-9|]+)\)\$", DOCKERFILE_YAML);
    assert!(!table.is_empty());
    assert_eq!(
        table, file_language_regex,
        "ignored_extensions vs display regex in dockerfile.yaml"
    );

    for ext in &table {
        let name = format!("Dockerfile.{ext}");
        assert_ne!(
            detect_language_from_path(&name),
            Some(Language::Dockerfile),
            "v2 treats {name} as a Dockerfile"
        );
        assert_ne!(
            Incremental::from_path(&name),
            Incremental::named("dockerfile"),
            "incremental treats {name} as a Dockerfile"
        );
    }
}
