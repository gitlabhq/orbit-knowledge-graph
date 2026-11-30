use std::collections::BTreeSet;
use std::io::Write;
use std::path::Path;

use anyhow::Result;

use super::{NoMatches, Options, find, scan, term};

pub(super) fn list(repo: Option<&Path>, paths: &[String], options: &Options) -> Result<()> {
    let root = crate::workspace::git_toplevel(repo.unwrap_or(Path::new(".")))?;
    let scope = crate::workspace::repo_relative_paths(&root, paths);
    let files = scan::files(&root, &scope, options)?;
    print(files, options)
}

pub(super) fn without_match(
    repo: Option<&Path>,
    paths: &[String],
    query: &str,
    options: &Options,
) -> Result<()> {
    let terms = term::parse_query(query, options.fixed)
        .ok_or_else(|| anyhow::anyhow!("no usable search terms in query: {query:?}"))?;
    let (_, matcher) = term::matcher_or_literal(terms, options)?;
    let root = crate::workspace::git_toplevel(repo.unwrap_or(Path::new(".")))?;
    let mut notes = Vec::new();
    let scope = find::scope(&root, paths, &mut notes);
    let matched: BTreeSet<String> = scan::scan(&root, &scope, &matcher, options)?
        .into_iter()
        .filter(|hit| !hit.context)
        .map(|hit| hit.file)
        .collect();
    let files = scan::files(&root, &scope, options)?
        .into_iter()
        .filter(|file| !matched.contains(file))
        .collect();
    for note in &notes {
        eprintln!("orbit: {note}");
    }
    print(files, options)
}

pub(super) fn print(mut files: Vec<String>, options: &Options) -> Result<()> {
    files.sort();
    let end = if options.null { '\0' } else { '\n' };
    let mut out = std::io::stdout().lock();
    for file in &files {
        write!(out, "{file}{end}")?;
    }
    out.flush()?;
    match files.is_empty() {
        true => Err(NoMatches.into()),
        false => Ok(()),
    }
}
