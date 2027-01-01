use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const TOP_LAYERS: &[&[&str]] = &[
    &["base"],
    &["sst"],
    &["tree"],
    &["program", "sink"],
    &["session"],
    &["vm"],
    &["modules"],
];

const SUB_LAYERS: &[(&str, &[&[&str]])] = &[
    ("base", &[&["symbols"], &["val"], &["mod"]]),
    (
        "sst",
        &[&["budget"], &["segment"], &["table"], &["store"], &["mod"]],
    ),
    ("session", &[&["rel"], &["mod"]]),
    (
        "vm",
        &[
            &["view"],
            &["call_table", "pat"],
            &["index"],
            &["machine"],
            &["phases"],
            &["mod"],
        ],
    ),
    ("modules", &[&["mod"]]),
];

fn src_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn declared_mods(lib_rs: &str) -> BTreeSet<String> {
    lib_rs
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim().strip_prefix("pub mod ")?.strip_suffix(';')?;
            Some(trimmed.to_owned())
        })
        .collect()
}

fn collect_rs(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            collect_rs(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn crate_paths(src: &str) -> BTreeSet<(String, Option<String>)> {
    let mut out = BTreeSet::new();
    let mut rest = src;
    while let Some(idx) = rest.find("crate::") {
        rest = &rest[idx + "crate::".len()..];
        let first: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if first.is_empty() {
            continue;
        }
        let after_first = &rest[first.len()..];
        let second = after_first.strip_prefix("::").and_then(|tail| {
            let name: String = tail
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect();
            (!name.is_empty()).then_some(name)
        });
        out.insert((first, second));
    }
    out
}

#[test]
fn strict_bottom_up_layer_dag_and_unsafe_boundary() {
    let dir = src_dir();
    let lib_rs = fs::read_to_string(dir.join("lib.rs")).expect("read lib.rs");
    assert!(
        lib_rs.contains("#![forbid(unsafe_code)]"),
        "lib.rs must contain #![forbid(unsafe_code)]"
    );

    let mut top_rank: BTreeMap<&str, usize> = BTreeMap::new();
    for (layer, mods) in TOP_LAYERS.iter().enumerate() {
        for &m in *mods {
            assert!(top_rank.insert(m, layer).is_none(), "duplicate layer: {m}");
        }
    }
    let expected_top: BTreeSet<String> = top_rank.keys().map(|&s| s.to_owned()).collect();
    assert_eq!(
        declared_mods(&lib_rs),
        expected_top,
        "lib.rs pub mods must match TOP_LAYERS"
    );

    let mut sub_ranks: BTreeMap<&str, BTreeMap<&str, usize>> = BTreeMap::new();
    for &(parent, layers) in SUB_LAYERS {
        let mut map = BTreeMap::new();
        for (layer, mods) in layers.iter().enumerate() {
            for &m in *mods {
                assert!(
                    map.insert(m, layer).is_none(),
                    "duplicate sub-layer {parent}::{m}"
                );
            }
        }
        sub_ranks.insert(parent, map);
    }

    let mut files = Vec::new();
    collect_rs(&dir, &mut files);
    files.sort();

    let mut disk_top = BTreeSet::new();
    let mut violations = Vec::new();

    for file in &files {
        let rel = file.strip_prefix(&dir).expect("relative path");
        let components: Vec<String> = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect();
        if components == ["lib.rs"] {
            continue;
        }
        let top = components[0].strip_suffix(".rs").unwrap_or(&components[0]);
        disk_top.insert(top.to_owned());

        let Some(&file_top_layer) = top_rank.get(top) else {
            violations.push(format!("{}: unknown top-level module {top}", rel.display()));
            continue;
        };

        let sub_stem = if components.len() == 2 {
            components[1].strip_suffix(".rs")
        } else {
            None
        };

        if let (Some(sub_map), Some(stem)) = (sub_ranks.get(top), sub_stem)
            && !sub_map.contains_key(stem)
        {
            violations.push(format!(
                "{}: sub-module {top}::{stem} not in SUB_LAYERS",
                rel.display()
            ));
        }

        let src = fs::read_to_string(file).expect("read module");
        if src.contains("allow(unsafe_code)") || src.contains("unsafe") {
            violations.push(format!(
                "{} contains forbidden unsafe code or allow(unsafe_code)",
                rel.display()
            ));
        }

        for (dep_top, dep_sub) in crate_paths(&src) {
            let Some(&dep_top_layer) = top_rank.get(dep_top.as_str()) else {
                violations.push(format!(
                    "{} references unknown crate::{dep_top}",
                    rel.display()
                ));
                continue;
            };
            if dep_top_layer > file_top_layer {
                violations.push(format!(
                    "layer violation: {} (layer {file_top_layer}) imports crate::{dep_top} (layer {dep_top_layer})",
                    rel.display()
                ));
            } else if dep_top_layer == file_top_layer {
                if dep_top != top {
                    violations.push(format!(
                        "peer-layer violation: {} ({top}, layer {file_top_layer}) imports crate::{dep_top} (layer {dep_top_layer})",
                        rel.display()
                    ));
                } else if let (Some(sub_map), Some(cur_stem), Some(target_sub)) =
                    (sub_ranks.get(top), sub_stem, dep_sub.as_deref())
                    && let Some(&target_rank) = sub_map.get(target_sub)
                    && let Some(&cur_rank) = sub_map.get(cur_stem)
                    && target_rank >= cur_rank
                {
                    violations.push(format!(
                        "sub-layer violation: {} ({top}::{cur_stem} rank {cur_rank}) imports {top}::{target_sub} (rank {target_rank})",
                        rel.display()
                    ));
                }
            }
        }
    }

    assert_eq!(
        disk_top, expected_top,
        "every top-level src entry must be in TOP_LAYERS"
    );
    assert!(
        violations.is_empty(),
        "architecture guard failed:\n  {}",
        violations.join("\n  ")
    );
}

fn check_forbidden(
    dir: &Path,
    skip_rel: &[&str],
    forbidden: &[&str],
    violations: &mut Vec<String>,
) {
    if !dir.is_dir() {
        return;
    }
    let mut files = Vec::new();
    collect_rs(dir, &mut files);
    files.sort();
    for file in files {
        let rel = file.strip_prefix(dir).expect("relative path");
        let rel_str = rel.to_string_lossy();
        if skip_rel.iter().any(|&s| rel_str == s) {
            continue;
        }
        let src = fs::read_to_string(&file).expect("read source");
        for &needle in forbidden {
            if src.contains(needle) {
                violations.push(format!("{}: forbidden `{needle}`", file.display()));
            }
        }
    }
}

#[test]
fn abstraction_and_domain_boundaries() {
    let crates_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .to_path_buf();
    let mut violations = Vec::new();

    check_forbidden(
        &crates_dir.join("tree-vm-next/src/sst"),
        &[],
        &[
            "EDGE_PREFIX",
            "program_hash",
            "completed_phase",
            "Session",
            "crate::session",
        ],
        &mut violations,
    );
    check_forbidden(
        &crates_dir.join("tree-vm-next/src/vm"),
        &[],
        &["lz4_flex", "crate::sst", ".hot()", ".nodes["],
        &mut violations,
    );
    check_forbidden(
        &crates_dir.join("tree-vm-next/src"),
        &["tree.rs"],
        &[".nodes["],
        &mut violations,
    );
    check_forbidden(
        &crates_dir.join("tree-vm-utils/src"),
        &[],
        &[
            "code_graph_incremental",
            "ssa_lookup",
            "ssa_phi_prev",
            "ssa_before",
            "elsewhere",
            "in_files",
            "prefix_patterns",
            "instances",
            "S_PARSE",
            "IMPURE_NATIVES",
            "mount_kind",
            "/modules/core/kinds",
            ".hot()",
            ".nodes[",
        ],
        &mut violations,
    );
    check_forbidden(
        &crates_dir.join("code-graph-incremental/src"),
        &[],
        &[
            ".nodes[",
            "sst::to_bytes",
            "sst::from_bytes",
            ".store.hot()",
            ".rel.commit_with",
            "rules/export.yaml",
        ],
        &mut violations,
    );
    check_forbidden(
        &crates_dir.join("orbit-cli/src/commands/index/incremental"),
        &[],
        &[
            "tree_vm_next",
            "\"MANIFEST\"",
            "\"pack\"",
            "into_store",
            "for_each_store_output",
            ".nodes[",
            ".store.hot()",
        ],
        &mut violations,
    );
    check_forbidden(
        &crates_dir.join("indexer/src/modules/code/incremental"),
        &["tests.rs"],
        &[
            "tree_vm_next",
            "\"MANIFEST\"",
            "into_store",
            "for_each_store_output",
            ".nodes[",
            ".store.hot()",
            "\"file_rewrite_ms\"",
            "\"file_link_ms\"",
            "\"file_resolve_ms\"",
            "\"cross_file_resolve_ms\"",
            "\"canonicalize\"",
            "\"dissolve\"",
            "\"supertypes\"",
        ],
        &mut violations,
    );
    check_forbidden(
        &crates_dir.join("integration-tests-codegraph/src"),
        &[],
        &["tree_vm_next"],
        &mut violations,
    );
    for manifest in [
        "orbit-cli/Cargo.toml",
        "indexer/Cargo.toml",
        "integration-tests-codegraph/Cargo.toml",
    ] {
        let path = crates_dir.join(manifest);
        if path.is_file() {
            let src = fs::read_to_string(&path).expect("read Cargo.toml");
            if src.contains("tree-vm-next") {
                violations.push(format!(
                    "{}: forbidden direct `tree-vm-next` dependency",
                    path.display()
                ));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "boundary guard failed:\n  {}",
        violations.join("\n  ")
    );
}

fn assert_crate_layer_dag(src_dir: &Path, layers: &[&[&str]]) {
    let mut rank: BTreeMap<&str, usize> = BTreeMap::new();
    let mut expected: BTreeSet<String> = BTreeSet::new();
    for (idx, group) in layers.iter().enumerate() {
        for &module in *group {
            rank.insert(module, idx);
            expected.insert(module.to_owned());
        }
    }

    let mut files = Vec::new();
    collect_rs(src_dir, &mut files);
    files.sort();

    let mut disk_top = BTreeSet::new();
    let mut violations = Vec::new();
    for file in &files {
        let rel = file.strip_prefix(src_dir).expect("relative path");
        let components: Vec<String> = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect();
        if components == ["lib.rs"] {
            continue;
        }
        let top = components[0].strip_suffix(".rs").unwrap_or(&components[0]);
        disk_top.insert(top.to_owned());

        let Some(&file_rank) = rank.get(top) else {
            violations.push(format!("{}: unknown top-level module {top}", rel.display()));
            continue;
        };
        let src = fs::read_to_string(file).expect("read module");
        for (dep_top, _) in crate_paths(&src) {
            let Some(&dep_rank) = rank.get(dep_top.as_str()) else {
                violations.push(format!(
                    "{}: references unknown or facade crate::{dep_top}",
                    rel.display()
                ));
                continue;
            };
            if dep_rank > file_rank {
                violations.push(format!(
                    "layer violation: {} ({top}, layer {file_rank}) imports crate::{dep_top} (layer {dep_rank})",
                    rel.display()
                ));
            } else if dep_rank == file_rank && dep_top != top {
                violations.push(format!(
                    "peer-layer violation: {} ({top}, layer {file_rank}) imports crate::{dep_top} (layer {dep_rank})",
                    rel.display()
                ));
            }
        }
    }

    assert_eq!(
        disk_top,
        expected,
        "every top-level src entry in {} must be declared in layers",
        src_dir.display()
    );
    assert!(
        violations.is_empty(),
        "layer DAG guard failed for {}:\n  {}",
        src_dir.display(),
        violations.join("\n  ")
    );
}

#[test]
fn tree_vm_utils_strict_layer_dag() {
    let crates_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .to_path_buf();
    assert_crate_layer_dag(
        &crates_dir.join("tree-vm-utils/src"),
        &[
            &["ir"],
            &["modules"],
            &["analyze"],
            &["compile"],
            &["frontends"],
        ],
    );
}

#[test]
fn code_graph_incremental_strict_layer_dag() {
    let crates_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .to_path_buf();
    assert_crate_layer_dag(
        &crates_dir.join("code-graph-incremental/src"),
        &[
            &["error", "config"],
            &["frontend"],
            &["language"],
            &["modules"],
            &["plan"],
            &["sync"],
            &["backend", "profile"],
        ],
    );
}
