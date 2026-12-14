include!(concat!(env!("OUT_DIR"), "/rule_files.rs"));

pub const PIPELINE: &str = include_str!("../../code-graph-incremental/config/pipeline.yaml");

pub const TABLES: &str = include_str!("../../code-graph-incremental/config/tables.yaml");

pub fn source(path: &'static str, embedded: &'static str) -> &'static str {
    match std::env::var_os("CGI_RULES_DIR") {
        Some(root) => read_once(&root, path, &[(path, embedded)])[0].1,
        None => embedded,
    }
}

pub fn modules() -> &'static [(&'static str, &'static str)] {
    match std::env::var_os("CGI_RULES_DIR") {
        Some(root) => read_once(&root, "modules", MODULES),
        None => MODULES,
    }
}

fn read_once(
    root: &std::ffi::OsStr,
    key: &str,
    files: &[(&'static str, &'static str)],
) -> &'static [(&'static str, &'static str)] {
    type Read = &'static [(&'static str, &'static str)];
    static READ: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Read>>> =
        std::sync::LazyLock::new(Default::default);
    let mut read = READ.lock().expect("rule source cache");
    read.entry(key.to_string()).or_insert_with(|| {
        let texts: Vec<(&'static str, &'static str)> = files
            .iter()
            .map(|&(path, _)| {
                let full = std::path::Path::new(root).join(path);
                let text = std::fs::read_to_string(&full)
                    .unwrap_or_else(|e| panic!("{}: {e}", full.display()));
                (path, &*Box::leak(text.into_boxed_str()))
            })
            .collect();
        Box::leak(texts.into_boxed_slice())
    })
}
