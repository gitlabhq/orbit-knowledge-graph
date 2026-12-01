use std::{env, fs, path::Path};

fn main() {
    let mut code = String::from("pub const MODULES: &[(&str, &str)] = &[\n");
    for dir in ["config/rules", "config/lib", "langs"] {
        println!("cargo:rerun-if-changed={dir}");
        let mut names: Vec<String> = fs::read_dir(dir)
            .unwrap_or_else(|e| panic!("{dir}: {e}"))
            .filter_map(|e| {
                let path = e.ok()?.path();
                (path.extension()? == "yaml")
                    .then(|| path.file_name()?.to_str().map(str::to_owned))?
            })
            .collect();
        names.sort();
        for name in names {
            code += &format!(
                "    (\"{dir}/{name}\", include_str!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/{dir}/{name}\"))),\n"
            );
        }
    }
    code += "];\n";
    let out = Path::new(&env::var("OUT_DIR").expect("cargo sets OUT_DIR")).join("rule_files.rs");
    fs::write(out, code).expect("OUT_DIR is writable");
}
