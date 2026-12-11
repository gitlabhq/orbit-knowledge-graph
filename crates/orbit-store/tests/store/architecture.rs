use std::any::TypeId;
use std::fs;
use std::path::{Path, PathBuf};

use orbit_store::clickhouse::ClickHouseDatabase;
use orbit_store::ports::clock::{Clock, SystemClock};
use orbit_store::ports::database::SqlDatabase;
use orbit_store::protocol::plan::{FailureDecision, PlanAction};
use orbit_store::testkit::{FakeClock, MemoryDatabase};
use orbit_store::{
    BinaryVersion, Checksum, Dialect, MigrationRecord, MigrationStatus, MigrationStep, RunOutcome,
    ServerVersion, SqlPolicyError, StepKind, StepVersion, StoreBundle, StoreError, StoreMigrator,
    StoreName, StorePolicy, engine_clickhouse_bundle,
};

const MAX_AGENTS_LINES: usize = 60;

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn sorted_entry_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("read directory")
        .map(|entry| {
            entry
                .expect("read directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

fn collect_rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read directory") {
        let path = entry.expect("read directory entry").path();
        if path.is_dir() {
            collect_rust_files(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn extract_markdown_links(text: &str) -> Vec<&str> {
    let mut links = Vec::new();
    let mut rest = text;
    while let Some(open) = rest.find("](") {
        let after = &rest[open + 2..];
        let Some(close) = after.find(')') else {
            break;
        };
        links.push(after[..close].trim());
        rest = &after[close + 1..];
    }
    links
}

#[test]
fn top_level_source_layout_matches_the_five_layer_dag() {
    let src = crate_root().join("src");
    assert_eq!(
        sorted_entry_names(&src),
        [
            "api",
            "clickhouse",
            "lib.rs",
            "ports",
            "protocol",
            "runner",
            "testkit",
        ],
        "register every new top-level src/ module in tests/store/architecture.rs and scripts/linting/orbit-store/rules/"
    );
}

#[test]
fn agents_guide_stays_concise_and_its_relative_links_resolve() {
    let root = crate_root();
    let path = root.join("AGENTS.md");
    let raw = fs::read_to_string(&path).expect("read crates/orbit-store/AGENTS.md");
    let text = raw.trim();
    assert!(!text.is_empty(), "AGENTS.md must not be empty");

    let lines = text.lines().count();
    assert!(
        lines <= MAX_AGENTS_LINES,
        "AGENTS.md has {lines} lines (max {MAX_AGENTS_LINES}); move mechanical rules to ast-grep or clippy"
    );

    for target in extract_markdown_links(text) {
        if target.is_empty()
            || target.starts_with('#')
            || target.starts_with("http://")
            || target.starts_with("https://")
            || target.starts_with("mailto:")
        {
            continue;
        }
        let file_part = target.split('#').next().unwrap_or("");
        if file_part.is_empty() {
            continue;
        }
        let resolved = root.join(file_part);
        assert!(
            resolved.exists(),
            "AGENTS.md has broken relative link {target:?}"
        );
    }
}

#[test]
fn source_files_contain_no_ast_grep_suppression() {
    let suppression = concat!("ast-grep", "-ignore");
    let mut files = Vec::new();
    collect_rust_files(&crate_root().join("src"), &mut files);
    for path in files {
        let content = fs::read_to_string(&path).expect("read rust source file");
        assert!(
            !content.contains(suppression),
            "{} contains {suppression}, which hides architecture lint findings",
            path.display()
        );
    }
}

fn require_type<T: 'static>() -> TypeId {
    TypeId::of::<T>()
}

fn require_trait<T: ?Sized + 'static>() -> TypeId {
    TypeId::of::<T>()
}

#[test]
fn golden_architecture_spine_stays_exported_by_layer() {
    let golden_types = [
        require_type::<StoreName>(),
        require_type::<BinaryVersion>(),
        require_type::<Dialect>(),
        require_type::<StepVersion>(),
        require_type::<StepKind>(),
        require_type::<Checksum>(),
        require_type::<ServerVersion>(),
        require_type::<StorePolicy>(),
        require_type::<MigrationStatus>(),
        require_type::<MigrationStep>(),
        require_type::<StoreBundle>(),
        require_type::<MigrationRecord>(),
        require_type::<RunOutcome>(),
        require_type::<SqlPolicyError>(),
        require_type::<StoreError>(),
        require_type::<PlanAction>(),
        require_type::<FailureDecision>(),
        require_type::<SystemClock>(),
        require_type::<StoreMigrator>(),
        require_type::<ClickHouseDatabase>(),
        require_type::<FakeClock>(),
        require_type::<MemoryDatabase>(),
        require_trait::<dyn Clock>(),
        require_trait::<dyn SqlDatabase>(),
    ];
    let _embedded_entrypoint: fn() -> Result<StoreBundle, StoreError> = engine_clickhouse_bundle;
    assert_eq!(golden_types.len(), 24);
}
