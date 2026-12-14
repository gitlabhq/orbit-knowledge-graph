use std::{
    env, fs,
    path::{Path, PathBuf},
};

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    println!("cargo:rerun-if-changed={}", dir.display());
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.expect("readable directory entry").path();
        if path.is_dir() {
            walk(&path, out);
        } else if path.extension().is_some_and(|e| e == "yaml") {
            out.push(path);
        }
    }
}

fn main() {
    let rules_root = Path::new("../code-graph-incremental");
    println!(
        "cargo:rerun-if-changed={}",
        rules_root.join("config/pipeline.yaml").display()
    );
    println!(
        "cargo:rerun-if-changed={}",
        rules_root.join("config/tables.yaml").display()
    );
    let mut paths = Vec::new();
    for dir in ["config/rules", "config/lib", "langs"] {
        walk(&rules_root.join(dir), &mut paths);
    }
    paths.sort();
    let mut code = String::from("pub const MODULES: &[(&str, &str)] = &[\n");
    for path in paths {
        let rel = path
            .strip_prefix(rules_root)
            .expect("rule path under code-graph-incremental");
        let rel_str = rel.to_str().expect("UTF-8 rule path");
        code += &format!(
            "    (\"{rel_str}\", include_str!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/../code-graph-incremental/{rel_str}\"))),\n"
        );
    }
    code += "];\n";
    let out = Path::new(&env::var("OUT_DIR").expect("cargo sets OUT_DIR")).join("rule_files.rs");
    fs::write(out, code).expect("OUT_DIR is writable");
}
