//! The code-indexing pipeline's YAML: pipeline.yaml, the shared rule files
//! and the libraries they import, embedded at build time.

include!(concat!(env!("OUT_DIR"), "/rule_files.rs"));

pub const PIPELINE: &str = include_str!("../config/pipeline.yaml");

/// The YAML at `path` under the crate: read from `CGI_RULES_DIR` when that is
/// set, once per run, so a rules change needs no rebuild; embedded otherwise.
pub fn source(path: &str, embedded: &'static str) -> &'static str {
    match std::env::var_os("CGI_RULES_DIR") {
        Some(root) => read_once(&root, path, vec![("", path.to_string())])[0].1,
        None => embedded,
    }
}

/// Each rule file of `dir`, as `source` reads it.
pub fn sources(
    dir: &str,
    files: &'static [(&'static str, &'static str)],
) -> &'static [(&'static str, &'static str)] {
    match std::env::var_os("CGI_RULES_DIR") {
        Some(root) => {
            let paths = files
                .iter()
                .map(|&(name, _)| (name, format!("{dir}/{name}.yaml")))
                .collect();
            read_once(&root, dir, paths)
        }
        None => files,
    }
}

/// The named files under `root`, read and kept for the run the first time
/// `key` asks for them.
fn read_once(
    root: &std::ffi::OsStr,
    key: &str,
    paths: Vec<(&'static str, String)>,
) -> &'static [(&'static str, &'static str)] {
    type Read = &'static [(&'static str, &'static str)];
    static READ: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Read>>> =
        std::sync::LazyLock::new(Default::default);
    let mut read = READ.lock().expect("rule source cache");
    read.entry(key.to_string()).or_insert_with(|| {
        let texts: Vec<(&'static str, &'static str)> = paths
            .into_iter()
            .map(|(name, path)| {
                let full = std::path::Path::new(root).join(path);
                let text = std::fs::read_to_string(&full)
                    .unwrap_or_else(|e| panic!("{}: {e}", full.display()));
                (name, &*Box::leak(text.into_boxed_str()))
            })
            .collect();
        Box::leak(texts.into_boxed_slice())
    })
}
