use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result};

use grep_regex::RegexMatcher;
use grep_searcher::{BinaryDetection, Searcher, SearcherBuilder, Sink, SinkContext, SinkMatch};

use super::Options;

use super::defs::Def;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Hit {
    pub(super) file: String,
    pub(super) line: usize,
    pub(super) text: String,
    pub(super) def: Option<Def>,
    pub(super) imports: Vec<String>,
    pub(super) calls: Vec<String>,
    pub(super) in_tests: bool,
    pub(super) context: bool,
}

struct Collect<'a> {
    file: &'a str,
    hits: Vec<Hit>,
    max_count: Option<u64>,
    matched: u64,
}

impl Collect<'_> {
    fn push(&mut self, line: Option<u64>, bytes: &[u8], context: bool) {
        self.hits.push(Hit {
            file: self.file.to_string(),
            line: line.unwrap_or(0) as usize,
            text: String::from_utf8_lossy(bytes)
                .trim_end_matches(['\n', '\r'])
                .to_string(),
            def: None,
            imports: Vec::new(),
            calls: Vec::new(),
            in_tests: false,
            context,
        });
    }
}

impl Sink for Collect<'_> {
    type Error = std::io::Error;

    fn matched(&mut self, _: &Searcher, found: &SinkMatch<'_>) -> std::io::Result<bool> {
        self.push(found.line_number(), found.bytes(), false);
        self.matched += 1;
        Ok(self.max_count.is_none_or(|max| self.matched < max))
    }

    fn context(&mut self, _: &Searcher, around: &SinkContext<'_>) -> std::io::Result<bool> {
        self.push(around.line_number(), around.bytes(), true);
        Ok(true)
    }
}

const READERS: usize = 8;

fn walker(repo: &Path, scope: &Scope, options: &Options) -> Result<ignore::WalkBuilder> {
    builder(&scope.roots(repo), repo, options)
}

fn builder(
    roots: &[std::path::PathBuf],
    base: &Path,
    options: &Options,
) -> Result<ignore::WalkBuilder> {
    let mut walk = ignore::WalkBuilder::new(&roots[0]);
    for root in &roots[1..] {
        walk.add(root);
    }

    walk.hidden(false)
        .threads(READERS.max(std::thread::available_parallelism().map_or(1, usize::from)))
        .require_git(false)
        .filter_entry(|entry| entry.file_name() != ".git");

    if !options.globs.is_empty() {
        let mut globs = ignore::overrides::OverrideBuilder::new(base);
        for glob in &options.globs {
            globs
                .add(glob)
                .with_context(|| format!("invalid glob {glob:?}"))?;
        }
        walk.overrides(globs.build()?);
    }

    if !options.types.is_empty() || !options.types_not.is_empty() {
        let mut types = ignore::types::TypesBuilder::new();
        types.add_defaults();
        for name in &options.types {
            types.select(name);
        }
        for name in &options.types_not {
            types.negate(name);
        }
        walk.types(types.build()?);
    }

    Ok(walk)
}

pub(super) fn files(repo: &Path, paths: &[String], options: &Options) -> Result<Vec<String>> {
    let scope = Scope::new(repo, paths)?;
    let scope = &scope;

    let found = Mutex::new(Vec::new());
    walker(repo, scope, options)?.build_parallel().run(|| {
        let found = &found;
        Box::new(move |entry| {
            if let Some(file) = entry
                .ok()
                .and_then(|entry| scoped_file(repo, scope, &entry))
            {
                found.lock().unwrap().push(file);
            }
            ignore::WalkState::Continue
        })
    });
    Ok(found.into_inner().unwrap())
}

fn scoped_file(repo: &Path, scope: &Scope, entry: &ignore::DirEntry) -> Option<String> {
    entry.file_type().filter(|kind| kind.is_file())?;
    let relative = entry.path().strip_prefix(repo).ok()?;
    let file = relative.to_string_lossy().replace('\\', "/");
    scope.contains(&file).then_some(file)
}

pub(super) fn scan(
    repo: &Path,
    paths: &[String],
    matcher: &RegexMatcher,
    options: &Options,
) -> Result<Vec<Hit>> {
    let scope = Scope::new(repo, paths)?;
    let walk = walker(repo, &scope, options)?;

    Ok(search(walk, matcher, options, |entry| {
        scoped_file(repo, &scope, entry)
    }))
}

pub(super) fn scan_paths(
    paths: &[String],
    matcher: &RegexMatcher,
    options: &Options,
) -> Result<Vec<Hit>> {
    let roots: Vec<std::path::PathBuf> = match paths.is_empty() {
        true => vec![".".into()],
        false => paths.iter().map(std::path::PathBuf::from).collect(),
    };
    let walk = builder(&roots, &std::env::current_dir()?, options)?;

    Ok(search(walk, matcher, options, |entry| {
        entry.file_type().filter(|kind| kind.is_file())?;
        Some(entry.path().to_string_lossy().into_owned())
    }))
}

fn search(
    walk: ignore::WalkBuilder,
    matcher: &RegexMatcher,
    options: &Options,
    label: impl Fn(&ignore::DirEntry) -> Option<String> + Sync,
) -> Vec<Hit> {
    let found = Mutex::new(Vec::new());
    let label = &label;

    walk.build_parallel().run(|| {
        let mut searcher = SearcherBuilder::new()
            .binary_detection(BinaryDetection::quit(0))
            .line_number(true)
            .invert_match(options.invert)
            .before_context(options.before)
            .after_context(options.after)
            .build();
        let found = &found;

        Box::new(move |entry| {
            let Some((file, entry)) = entry.ok().and_then(|entry| Some((label(&entry)?, entry)))
            else {
                return ignore::WalkState::Continue;
            };

            let mut sink = Collect {
                file: &file,
                hits: Vec::new(),
                max_count: options.max_count,
                matched: 0,
            };
            let _ = searcher.search_path(matcher, entry.path(), &mut sink);
            if sink.matched > 0 {
                found.lock().unwrap().extend(sink.hits);
            }
            ignore::WalkState::Continue
        })
    });
    found.into_inner().unwrap()
}

struct Scope {
    globs: Option<globset::GlobSet>,
    prefixes: Vec<String>,
}

impl Scope {
    fn new(repo: &Path, paths: &[String]) -> Result<Self> {
        let root = dunce::canonicalize(repo)?;
        let mut globs = globset::GlobSetBuilder::new();
        let (mut globbed, mut prefixes, mut missing, mut outside) =
            (false, Vec::new(), Vec::new(), Vec::new());
        for path in paths.iter().map(|p| p.trim_end_matches('/')) {
            match dunce::canonicalize(repo.join(path)) {
                Ok(full) if full.starts_with(&root) => prefixes.push(path.to_string()),
                Ok(_) => outside.push(path),
                Err(_) if path.contains(['*', '?', '[']) => {
                    for pattern in [path.to_string(), format!("{path}/**")] {
                        globs.add(
                            globset::Glob::new(&pattern)
                                .with_context(|| format!("invalid path glob {path:?}"))?,
                        );
                    }
                    globbed = true;
                }
                Err(_) => missing.push(path),
            }
        }
        anyhow::ensure!(
            outside.is_empty(),
            "paths outside the repository: {}",
            outside.join(", ")
        );
        for path in &missing {
            eprintln!("orbit: {path}: No such file or directory");
        }
        anyhow::ensure!(
            missing.is_empty() || globbed || !prefixes.is_empty(),
            "no such path in the repository: {}",
            missing.join(", ")
        );
        Ok(Self {
            globs: globbed.then(|| globs.build()).transpose()?,
            prefixes,
        })
    }

    fn roots(&self, repo: &Path) -> Vec<std::path::PathBuf> {
        if self.globs.is_some() || self.prefixes.is_empty() {
            return vec![repo.to_path_buf()];
        }
        let mut sorted = self.prefixes.clone();
        sorted.sort();
        let mut kept: Vec<String> = Vec::new();
        for path in sorted {
            if !kept.iter().any(|outer| within(&path, outer)) {
                kept.push(path);
            }
        }
        kept.iter().map(|path| repo.join(path)).collect()
    }

    fn contains(&self, path: &str) -> bool {
        self.globs.as_ref().is_none_or(|globs| {
            globs.is_match(path) || self.prefixes.iter().any(|scope| within(path, scope))
        })
    }
}

fn within(path: &str, scope: &str) -> bool {
    path.strip_prefix(scope)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::grep::term::{Term, matcher};

    #[test]
    fn scan_reads_the_working_tree_like_ripgrep() {
        let repo = tempfile::tempdir().unwrap();
        for (path, body) in [
            (".gitignore", "dist/\n"),
            ("src/a.rs", "x\nmarkInSync();\n"),
            ("dist/c.js", "markInSync();\n"),
        ] {
            let full = repo.path().join(path);
            std::fs::create_dir_all(full.parent().unwrap()).unwrap();
            std::fs::write(full, body).unwrap();
        }
        let options = Options {
            before: 1,
            ..Options::default()
        };
        let found = matcher(&[Term::parse("mark_in_sync").fold()], &options).unwrap();
        let hits = scan(repo.path(), &[], &found, &options).unwrap();
        let lines: Vec<(&str, usize, bool)> = hits
            .iter()
            .map(|h| (h.file.as_str(), h.line, h.context))
            .collect();
        assert_eq!(lines, [("src/a.rs", 1, true), ("src/a.rs", 2, false)]);
        let exact = matcher(&[Term::parse("mark_in_sync")], &options).unwrap();
        assert!(scan(repo.path(), &[], &exact, &options).unwrap().is_empty());

        let exact_case = matcher(&[Term::parse("markinsync")], &options).unwrap();
        assert!(
            scan(repo.path(), &[], &exact_case, &options)
                .unwrap()
                .is_empty()
        );

        let smart_options = Options {
            smart_case: true,
            ..options.clone()
        };
        let smart = matcher(&[Term::parse("markinsync")], &smart_options).unwrap();
        assert_eq!(
            scan(repo.path(), &[], &smart, &smart_options)
                .unwrap()
                .len(),
            2
        );
        let cased = matcher(&[Term::parse("MarkInSync")], &smart_options).unwrap();
        assert!(
            scan(repo.path(), &[], &cased, &smart_options)
                .unwrap()
                .is_empty()
        );
    }
}
