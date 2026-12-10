use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

const LAYERS: &[&[&str]] = &[
    &["arena"],
    &["val"],
    &["tree"],
    &["ir"],
    &["store"],
    &["eval"],
    &["index"],
    &["std", "load"],
    &["run"],
];

fn src_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn declared_mods(lib_rs: &str) -> BTreeSet<String> {
    lib_rs
        .lines()
        .filter_map(|line| {
            let s = line.trim().strip_prefix("pub mod ")?.strip_suffix(';')?;
            Some(s.to_owned())
        })
        .collect()
}

fn crate_refs(src: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut rest = src;
    while let Some(i) = rest.find("crate::") {
        rest = &rest[i + "crate::".len()..];
        let name: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if !name.is_empty() {
            out.insert(name);
        }
    }
    out
}

#[test]
fn strict_bottom_up_layer_dag_and_unsafe_boundary() {
    let dir = src_dir();
    let lib_rs = fs::read_to_string(dir.join("lib.rs")).expect("read lib.rs");
    assert!(
        lib_rs.contains("#![deny(unsafe_code)]"),
        "lib.rs must contain #![deny(unsafe_code)]"
    );

    let mut rank: BTreeMap<&str, usize> = BTreeMap::new();
    for (layer, mods) in LAYERS.iter().enumerate() {
        for &m in *mods {
            assert!(
                rank.insert(m, layer).is_none(),
                "duplicate layer entry: {m}"
            );
        }
    }
    let expected: BTreeSet<String> = rank.keys().map(|&s| s.to_owned()).collect();
    assert_eq!(
        declared_mods(&lib_rs),
        expected,
        "lib.rs pub mods must match LAYERS"
    );

    let mut disk_mods = BTreeSet::new();
    for entry in fs::read_dir(&dir).expect("read src dir") {
        let path = entry.expect("entry").path();
        if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let stem = path.file_stem().expect("stem").to_str().expect("utf8");
            if stem != "lib" {
                disk_mods.insert(stem.to_owned());
            }
        }
    }
    assert_eq!(disk_mods, expected, "every src/*.rs file must be in LAYERS");

    let mut violations = Vec::new();
    for (&m, &layer) in &rank {
        let src = fs::read_to_string(dir.join(format!("{m}.rs"))).expect("read module");
        if m != "arena" && src.contains("allow(unsafe_code)") {
            violations.push(format!("{m}.rs enables unsafe_code (only arena.rs may)"));
        }
        for dep in crate_refs(&src) {
            match rank.get(dep.as_str()) {
                None => violations.push(format!("{m}.rs references unknown crate::{dep}")),
                Some(&dep_layer) if dep_layer >= layer => violations.push(format!(
                    "layer violation: {m}.rs (layer {layer}) imports crate::{dep} (layer {dep_layer})"
                )),
                Some(_) => {}
            }
        }
    }

    assert!(
        violations.is_empty(),
        "architecture guard failed:\n  {}",
        violations.join("\n  ")
    );
}
