use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Result;

use super::{NoMatches, Options, render, scan, term};

pub(super) fn applies(repo: Option<&Path>, paths: &[String]) -> bool {
    let local: Vec<PathBuf> = paths
        .iter()
        .filter_map(|path| dunce::canonicalize(path).ok())
        .collect();
    if local.len() < paths.len() {
        return false;
    }
    let root = crate::workspace::git_toplevel(repo.unwrap_or(Path::new(".")))
        .ok()
        .and_then(|root| dunce::canonicalize(root).ok());
    match root {
        Some(root) => local.iter().any(|path| !path.starts_with(&root)),
        None => true,
    }
}

pub(super) fn search(query: &str, paths: &[String], options: &Options) -> Result<()> {
    let terms = term::parse_query(query, options.fixed)
        .ok_or_else(|| anyhow::anyhow!("no usable search terms in query: {query:?}"))?;
    let (terms, matcher) = term::matcher_or_literal(terms, options)?;
    let mut hits = scan::scan_paths(paths, &matcher, options)?;
    hits.sort_by(|a, b| a.file.cmp(&b.file).then(a.line.cmp(&b.line)));
    let mut notes = Vec::new();
    let rendered = render::render(&hits, &terms, options, None, &mut notes)?;
    let mut out = std::io::stdout().lock();
    write!(out, "{rendered}")?;
    out.flush()?;
    for note in &notes {
        eprintln!("orbit: {note}");
    }
    match hits.iter().any(|hit| !hit.context) {
        true => Ok(()),
        false => Err(NoMatches.into()),
    }
}
