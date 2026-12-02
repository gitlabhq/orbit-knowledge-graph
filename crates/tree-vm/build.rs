fn main() {
    let root = format!(
        "{}/testkit/suites",
        std::env::var("CARGO_MANIFEST_DIR").unwrap()
    );
    let mut tests = Vec::new();
    find(&root, &root, &mut tests);
    tests.sort();
    let code: String = tests
        .iter()
        .map(|(name, path)| format!("#[test]\nfn {name}() {{ harness::run({path:?}); }}\n"))
        .collect();
    std::fs::write(
        format!("{}/testkit.rs", std::env::var("OUT_DIR").unwrap()),
        code,
    )
    .unwrap();
    println!("cargo::rerun-if-changed=testkit/suites");
}

fn find(root: &str, dir: &str, out: &mut Vec<(String, String)>) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            println!("cargo::rerun-if-changed={}", path.display());
            find(root, path.to_str().unwrap(), out);
        } else if path.extension().is_some_and(|e| e == "yaml") {
            let abs = path.to_str().unwrap().replace('\\', "/");
            let name = abs[root.len() + 1..]
                .trim_end_matches(".yaml")
                .replace(['/', '.', '-'], "_");
            out.push((name, abs));
        }
    }
}
