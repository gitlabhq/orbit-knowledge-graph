#[path = "src/protocol/sql_rules.rs"]
mod sql_rules;

use std::collections::BTreeSet;
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use sql_rules::{RuleKind, check_clickhouse_sql};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let stores_dir = locate_stores_dir();
    let engine_dir = stores_dir.join("engine").join("clickhouse");
    println!("cargo:rerun-if-changed={}", engine_dir.display());

    let files = collect_sql_files(&engine_dir);
    check_step_files(&files);

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR must be set"));
    let generated = render_embedded_steps(&files);
    fs::write(out_dir.join("embedded_stores.rs"), generated).expect("write embedded_stores.rs");
}

fn locate_stores_dir() -> PathBuf {
    if let Ok(path) = env::var("STORES_DIR") {
        return PathBuf::from(path);
    }
    let manifest_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR must be set"));
    manifest_dir.join("../..").join("stores")
}

fn collect_sql_files(dir: &Path) -> Vec<(String, PathBuf, String)> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", dir.display()))
    {
        let path = entry.expect("read store directory entry").path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("sql") {
            continue;
        }
        println!("cargo:rerun-if-changed={}", path.display());
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("SQL filename must be UTF-8")
            .to_owned();
        let sql = fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
        entries.push((name, path, sql));
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries
}

fn check_step_files(files: &[(String, PathBuf, String)]) {
    let mut seen_versions = BTreeSet::new();
    for (filename, path, sql) in files {
        let (version, kind) = parse_step_version_and_kind(filename)
            .unwrap_or_else(|| panic!("invalid migration filename: {}", path.display()));
        assert!(
            seen_versions.insert(version),
            "duplicate migration version {version} in {}",
            path.display()
        );
        if let Err(violation) = check_clickhouse_sql(kind, sql) {
            panic!(
                "migration {} violates metadata-only SQL rules: {violation:?}",
                path.display()
            );
        }
    }
    assert!(
        seen_versions.contains(&0),
        "stores/engine/clickhouse requires 000_baseline.sql"
    );
}

fn parse_step_version_and_kind(filename: &str) -> Option<(u32, RuleKind)> {
    let stem = filename.strip_suffix(".sql")?;
    let (digits, rest) = stem.split_once('_')?;
    if digits.len() < 3 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let version: u32 = digits.parse().ok()?;
    if version == u32::MAX {
        return None;
    }
    if rest == "baseline" {
        return (version == 0).then_some((version, RuleKind::Baseline));
    }
    if version == 0 {
        return None;
    }
    if rest.starts_with("expand_") {
        return Some((version, RuleKind::Expand));
    }
    if rest.starts_with("contract_") {
        return Some((version, RuleKind::Contract));
    }
    None
}

fn render_embedded_steps(files: &[(String, PathBuf, String)]) -> String {
    let mut output = String::from("pub const ENGINE_CLICKHOUSE_STEPS: &[(&str, &str)] = &[\n");
    for (filename, path, _) in files {
        let canonical = path.canonicalize().unwrap_or_else(|_| path.clone());
        let path_str = canonical.to_string_lossy();
        let _ = writeln!(
            &mut output,
            "    ({filename:?}, include_str!({path_str:?})),"
        );
    }
    output.push_str("];\n");
    output
}
