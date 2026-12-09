use std::any::TypeId;
use std::fs;
use std::path::{Path, PathBuf};

use indexing_engine_next::backend::{
    Backend, Clock, Delivery, EventConsumer, EventDelivery, EventStream, InFlight, TaskMessage,
    TaskProgress, TaskQueue, TimerKey, VersionedStore, WorkerKey,
};
use indexing_engine_next::event::{EngineEvent, Observer};
use indexing_engine_next::lease::{
    Claim, Fence, HeldLease, Hold, HolderId, Lease, LeaseRules, Renewal,
};
use indexing_engine_next::ledger::{JobSummary, Ledger, LedgerEntry, LogLedger, TaskEnd};
use indexing_engine_next::nats::{NatsSettings, open_backend};
use indexing_engine_next::testkit::memory::MemoryBackend;
use indexing_engine_next::testkit::{MemoryLedger, Testkit};
use indexing_engine_next::{
    BuildError, Engine, EngineBuilder, EngineConfig, Fired, JobId, Key, Lane, LaneConfig, LaneId,
    Module, NonZeroDuration, Outcome, PlanContext, Planner, PoolConfig, ReconcileContext,
    Reconciler, TaskContext, TaskError, TaskId, Tenant, TimerConfig, Trigger, Worker,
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
            "engine",
            "lib.rs",
            "nats",
            "ports",
            "prelude.rs",
            "protocol",
            "testkit",
        ],
        "register every new top-level src/ module in tests/architecture.rs, and propose any scripts/linting/indexing-engine-next/rules/ update on the issue (Excluded path)"
    );

    let loops = src.join("engine/loops");
    assert_eq!(
        sorted_entry_names(&loops),
        ["lane", "mod.rs", "reconcile", "trigger"],
        "register every new loop under src/engine/loops/ in tests/architecture.rs, and propose any scripts/linting/indexing-engine-next/rules/ update on the issue (Excluded path)"
    );
}

#[test]
fn agents_guide_stays_concise_and_its_relative_links_resolve() {
    let root = crate_root();
    let path = root.join("AGENTS.md");
    let raw = fs::read_to_string(&path).expect("read crates/indexing-engine-next/AGENTS.md");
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
    #[expect(dead_code, reason = "compile-time golden trait contract check")]
    trait GoldenFlowTraits {
        type Worker: Worker;
        type Planner: Planner;
        type Reconciler: Reconciler;
    }
    let golden_types = [
        require_type::<EngineConfig>(),
        require_type::<LaneConfig>(),
        require_type::<PoolConfig>(),
        require_type::<TimerConfig>(),
        require_type::<NonZeroDuration>(),
        require_type::<Lane>(),
        require_type::<LaneId>(),
        require_type::<JobId>(),
        require_type::<TaskId>(),
        require_type::<Key>(),
        require_type::<Tenant>(),
        require_type::<Trigger>(),
        require_type::<Fired>(),
        require_type::<TaskError>(),
        require_type::<PlanContext>(),
        require_type::<ReconcileContext>(),
        require_type::<Outcome<()>>(),
        require_type::<TaskContext<indexing_engine_next::Shared>>(),
        require_type::<TaskContext<indexing_engine_next::Exclusive>>(),
        require_type::<Lease>(),
        require_type::<HeldLease>(),
        require_type::<Hold>(),
        require_type::<LeaseRules>(),
        require_type::<Fence>(),
        require_type::<Claim>(),
        require_type::<Renewal>(),
        require_type::<HolderId>(),
        require_type::<Backend>(),
        require_type::<Delivery>(),
        require_type::<EventConsumer>(),
        require_type::<EventDelivery>(),
        require_type::<TaskMessage>(),
        require_type::<TaskProgress>(),
        require_type::<WorkerKey>(),
        require_type::<TimerKey>(),
        require_type::<LedgerEntry>(),
        require_type::<TaskEnd>(),
        require_type::<JobSummary>(),
        require_type::<LogLedger>(),
        require_type::<EngineEvent>(),
        require_type::<Engine>(),
        require_type::<EngineBuilder>(),
        require_type::<Module>(),
        require_type::<BuildError>(),
        require_type::<NatsSettings>(),
        require_type::<Testkit>(),
        require_type::<MemoryBackend>(),
        require_type::<MemoryLedger>(),
        require_trait::<dyn Clock>(),
        require_trait::<dyn TaskQueue>(),
        require_trait::<dyn EventStream>(),
        require_trait::<dyn InFlight>(),
        require_trait::<dyn VersionedStore<WorkerKey, Lease>>(),
        require_trait::<dyn Ledger>(),
        require_trait::<dyn Observer>(),
    ];
    let _builder_entrypoint: fn() -> EngineBuilder = Engine::builder;
    let _nats_entrypoint = open_backend;
    assert_eq!(golden_types.len(), 55);
}
