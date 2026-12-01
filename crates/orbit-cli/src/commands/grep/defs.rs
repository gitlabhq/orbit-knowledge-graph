use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;

use anyhow::Result;
use duckdb_client::search::NodeHydrator;
use duckdb_client::{DuckDbClient, i64_column, sql_lit, string_column};
use grep_matcher::Matcher;
use grep_regex::RegexMatcher;

use super::rank::{is_code, is_test, names};
use super::scan::Hit;
use super::term::Term;
use super::{Options, Output};
use crate::workspace::GitInfo;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Def {
    pub(super) name: String,
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) id: i64,
    pub(super) kind: String,
    pub(super) owner: Option<String>,
}

type ImportsByLine = HashMap<(String, usize), Vec<(String, String)>>;
type CalleesBySource = HashMap<i64, Vec<(String, String)>>;

const DEF_FILES_PER_QUERY: usize = 500;
const LOOKUP_MAX_DEFINITIONS: usize = 3;
const LOOKUP_LINES: usize = 80;

const TEST_MODULES: &[&str] = &["test", "tests"];

const OWNER_KINDS: &[&str] = &["class", "enum", "impl", "interface", "struct", "trait"];

const CALLEES: &str = "SELECT e.source_id AS source, d.name AS name, d.fqn AS fqn
FROM gl_edge e
JOIN gl_definition d ON d.id = e.target_id
WHERE e.relationship_kind = 'CALLS' AND e.source_kind = 'Definition'
  AND e.target_kind = 'Definition' AND d.project_id = ?1 AND d.commit_sha = ?2
  AND e.source_id IN (SELECT unnest(string_split(?3, ','))::BIGINT)";

static CALLED_NAME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"([A-Za-z_][A-Za-z0-9_]*)\s*(?:::<[^()]*>\s*)?\(")
        .expect("valid called name regex")
});

static FQN_SEPARATOR: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"::|[.#/\\]").expect("valid separator regex"));

static TEST_ATTRIBUTE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(
        r#"^\s*#\[(?:cfg\((?:any\()?(?:test\b|feature\s*=\s*"test)|(?:\w+::)?test\b)"#,
    )
    .expect("valid test attribute regex")
});

struct Row {
    name: String,
    kind: String,
    id: i64,
    start: usize,
    end: usize,
}

impl Row {
    fn encloses(&self, other: &Row) -> bool {
        self.id != other.id && self.start <= other.start && other.end <= self.end
    }

    fn is_test_scope(&self, source: &[&str]) -> bool {
        let test_module =
            self.kind.eq_ignore_ascii_case("module") && TEST_MODULES.contains(&self.name.as_str());

        let mut attributes = source
            .get(..self.start.saturating_sub(1))
            .unwrap_or_default()
            .iter()
            .rev()
            .take_while(|line| {
                let line = line.trim_start();
                line.starts_with("#[") || line.starts_with("///")
            });
        test_module || attributes.any(|line| TEST_ATTRIBUTE.is_match(line))
    }
}

struct Candidate {
    def: Def,
    kind: String,
    in_tests: bool,
}

impl Candidate {
    fn contains(&self, line: usize) -> bool {
        self.def.start <= line && line <= self.def.end
    }
}

fn candidates(repo: &std::path::Path, file: &str, rows: &[Row]) -> Vec<Candidate> {
    let content = std::fs::read_to_string(repo.join(file)).unwrap_or_default();
    let source: Vec<&str> = content.lines().collect();

    let tests: Vec<&Row> = rows
        .iter()
        .filter(|row| row.is_test_scope(&source))
        .collect();
    let owners: Vec<&Row> = rows
        .iter()
        .filter(|row| {
            OWNER_KINDS
                .iter()
                .any(|kind| row.kind.eq_ignore_ascii_case(kind))
        })
        .collect();

    rows.iter()
        .map(|row| Candidate {
            def: Def {
                name: row.name.clone(),
                start: row.start,
                end: row.end,
                id: row.id,
                kind: row.kind.clone(),
                owner: owners
                    .iter()
                    .filter(|owner| owner.encloses(row))
                    .min_by_key(|owner| owner.end - owner.start)
                    .map(|owner| owner.name.clone()),
            },
            kind: row.kind.to_lowercase(),
            in_tests: tests
                .iter()
                .any(|test| test.id == row.id || test.encloses(row)),
        })
        .collect()
}

pub(super) fn attach_definitions(
    client: &DuckDbClient,
    git: &GitInfo,
    hits: &mut Vec<Hit>,
    alternatives: &[Term],
    kinds: &[String],
    edited: &BTreeSet<String>,
) -> Result<()> {
    let node = NodeHydrator::embedded("Definition")?;
    let mut files: Vec<&str> = hits
        .iter()
        .map(|h| h.file.as_str())
        .filter(|file| !edited.contains(*file))
        .collect();
    files.dedup();

    let mut rows: HashMap<String, Vec<Row>> = HashMap::new();
    for chunk in files.chunks(DEF_FILES_PER_QUERY) {
        let batches = client.query_arrow_json(
            &format!(
                "SELECT {file} AS file_path, {name} AS name, {kind} AS kind, {id} AS id,
       CAST({start} AS BIGINT) AS def_start, CAST({end} AS BIGINT) AS def_end
FROM {table}
WHERE {project} = ?1 AND {commit} = ?2 AND {fqn} NOT LIKE '%@%' AND {file} IN ({list})",
                file = node.column("file_path")?,
                name = node.column("name")?,
                kind = node.column("definition_type")?,
                id = node.column("id")?,
                start = node.column("start_line")?,
                end = node.column("end_line")?,
                table = node.table(),
                project = node.column("project_id")?,
                commit = node.column("commit_sha")?,
                fqn = node.column("fqn")?,
                list = chunk
                    .iter()
                    .map(|f| sql_lit(f))
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
            &[git.project_id.into(), git.commit_sha.clone().into()],
        )?;

        let (paths, names, kinds_col) = (
            string_column(&batches, "file_path"),
            string_column(&batches, "name"),
            string_column(&batches, "kind"),
        );
        let (ids, starts, ends) = (
            i64_column(&batches, "id"),
            i64_column(&batches, "def_start"),
            i64_column(&batches, "def_end"),
        );

        for i in 0..paths.len() {
            rows.entry(paths[i].clone()).or_default().push(Row {
                name: names[i].clone(),
                kind: kinds_col[i].clone(),
                id: ids[i],
                start: starts[i] as usize,
                end: ends[i] as usize,
            });
        }
    }

    let by_file: HashMap<String, Vec<Candidate>> = rows
        .iter()
        .map(|(file, rows)| (file.clone(), candidates(&git.repo_path, file, rows)))
        .collect();
    let imports = imports_by_line(client, git, &files)?;
    let wanted: Vec<String> = kinds.iter().map(|k| k.to_lowercase()).collect();

    hits.retain_mut(|hit| {
        let best = by_file.get(&hit.file).and_then(|defs| {
            defs.iter()
                .filter(|c| c.contains(hit.line))
                .min_by_key(|c| {
                    let named = c.def.start == hit.line
                        && alternatives.iter().any(|a| a.names(&c.def.name));
                    (
                        !named,
                        c.def.end <= c.def.start,
                        c.def.end - c.def.start,
                        OWNER_KINDS.contains(&c.kind.as_str()),
                        c.def.id,
                    )
                })
        });

        let keep =
            hit.context || wanted.is_empty() || best.is_some_and(|c| wanted.contains(&c.kind));
        hit.in_tests = is_test(&hit.file) || best.is_some_and(|c| c.in_tests);
        hit.def = best.map(|c| c.def.clone());

        if hit.def.is_none()
            && let Some(symbols) = imports.get(&(hit.file.clone(), hit.line))
        {
            let named: Vec<String> = symbols
                .iter()
                .filter(|(name, _)| alternatives.iter().any(|a| a.mentions(name)))
                .map(|(_, label)| label.clone())
                .collect();
            hit.imports = match named.is_empty() {
                true => symbols.iter().map(|(_, label)| label.clone()).collect(),
                false => named,
            };
        }
        keep
    });

    let matched: std::collections::HashSet<String> = hits
        .iter()
        .filter(|hit| !hit.context)
        .map(|hit| hit.file.clone())
        .collect();
    hits.retain(|hit| matched.contains(&hit.file));
    Ok(())
}

pub(super) fn attach_calls(
    client: &DuckDbClient,
    git: &GitInfo,
    hits: &mut [Hit],
    matcher: &RegexMatcher,
) -> Result<()> {
    let sources: BTreeSet<i64> = hits
        .iter()
        .filter(|hit| !hit.context)
        .filter_map(|hit| hit.def.as_ref().map(|def| def.id))
        .collect();
    if sources.is_empty() {
        return Ok(());
    }

    let callees = callees_by_source(client, git, &sources)?;
    for hit in hits.iter_mut().filter(|hit| !hit.context) {
        let Some(def) = &hit.def else {
            continue;
        };
        let Some(targets) = callees.get(&def.id) else {
            continue;
        };

        let mut matched = Vec::new();
        matcher.find_iter(hit.text.as_bytes(), |found| {
            matched.push(found.start()..found.end());
            true
        })?;

        for called in CALLED_NAME.captures_iter(&hit.text) {
            let Some(name) = called.get(1) else {
                continue;
            };
            let searched = matched
                .iter()
                .any(|span| span.start < name.end() && name.start() < span.end);
            let declared = hit.line == def.start && name.as_str() == def.name;
            if !searched || declared {
                continue;
            }

            let labels: BTreeSet<&String> = targets
                .iter()
                .filter(|(target, _)| target == name.as_str())
                .map(|(_, label)| label)
                .collect();
            let Some(&label) = labels.first().filter(|_| labels.len() == 1) else {
                continue;
            };
            if !hit.calls.contains(label) {
                hit.calls.push(label.clone());
            }
        }
    }
    Ok(())
}

fn callees_by_source(
    client: &DuckDbClient,
    git: &GitInfo,
    sources: &BTreeSet<i64>,
) -> Result<CalleesBySource> {
    let list = sources
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let batches = client.query_arrow_json(
        CALLEES,
        &[
            git.project_id.into(),
            git.commit_sha.clone().into(),
            list.into(),
        ],
    )?;
    let (ids, names, fqns) = (
        i64_column(&batches, "source"),
        string_column(&batches, "name"),
        string_column(&batches, "fqn"),
    );

    let mut by_source = CalleesBySource::new();
    for i in 0..ids.len() {
        let parts: Vec<&str> = FQN_SEPARATOR.split(&fqns[i]).collect();
        let label = parts[parts.len().saturating_sub(2)..].join("::");
        by_source
            .entry(ids[i])
            .or_default()
            .push((names[i].clone(), label));
    }
    Ok(by_source)
}

fn imports_by_line(client: &DuckDbClient, git: &GitInfo, files: &[&str]) -> Result<ImportsByLine> {
    let mut by_line = ImportsByLine::new();
    for chunk in files.chunks(DEF_FILES_PER_QUERY) {
        let list = chunk
            .iter()
            .map(|f| sql_lit(f))
            .collect::<Vec<_>>()
            .join(", ");
        let batches = client.query_arrow_json(
            &format!(
                "SELECT i.file_path AS file_path, CAST(i.start_line AS BIGINT) AS line,
       COALESCE(NULLIF(i.identifier_alias, ''), NULLIF(i.identifier_name, ''), i.import_path, '') AS name,
       COALESCE(any_value(d.file_path), '') AS target_file,
       CAST(COALESCE(any_value(d.start_line), 0) AS BIGINT) AS target_line
FROM gl_imported_symbol i
LEFT JOIN gl_edge e ON e.source_id = i.id AND e.source_kind = 'ImportedSymbol'
  AND e.relationship_kind = 'IMPORTS' AND e.target_kind = 'Definition'
LEFT JOIN gl_definition d ON d.id = e.target_id
WHERE i.project_id = ?1 AND i.commit_sha = ?2 AND i.file_path IN ({list})
GROUP BY ALL
ORDER BY 1, 2, min(i.start_byte)"
            ),
            &[git.project_id.into(), git.commit_sha.clone().into()],
        )?;
        let (paths, lines, names, targets, target_lines) = (
            string_column(&batches, "file_path"),
            i64_column(&batches, "line"),
            string_column(&batches, "name"),
            string_column(&batches, "target_file"),
            i64_column(&batches, "target_line"),
        );

        for i in 0..paths.len() {
            if targets[i].is_empty() {
                continue;
            }

            let label = format!("{}:{}", targets[i], target_lines[i]);
            let entry = by_line
                .entry((paths[i].clone(), lines[i] as usize))
                .or_default();
            if !entry.iter().any(|(_, existing)| *existing == label) {
                entry.push((names[i].clone(), label));
            }
        }
    }
    Ok(by_line)
}

pub(super) fn lookup(
    repo: &Path,
    hits: &[Hit],
    alternatives: &[Term],
    options: &Options,
) -> Option<String> {
    if options.invert
        || options.output != Output::Lines
        || options.before > 0
        || options.after > 0
        || options.function_context
    {
        return None;
    }

    alternatives.iter().find_map(|term| {
        if term.is_regex() {
            return None;
        }

        let only = std::slice::from_ref(term);
        let mut seen = HashSet::new();
        let named: Vec<&Hit> = hits
            .iter()
            .filter(|h| !h.context && names(h, only))
            .filter(|h| h.def.as_ref().is_some_and(|d| seen.insert(d.id)))
            .collect();
        if named.len() > LOOKUP_MAX_DEFINITIONS {
            return None;
        }

        let hit = named
            .iter()
            .min_by_key(|h| (!is_code(&h.file), is_test(&h.file)))?;
        let def = hit.def.as_ref()?;

        let content = std::fs::read_to_string(repo.join(&hit.file)).ok()?;
        let lines: Vec<&str> = content.lines().collect();
        let end = def.end.min(lines.len()).min(def.start + LOOKUP_LINES - 1);
        let others = match named.len() {
            1 => String::new(),
            n => format!(" (1 of {n}; the others are in the rows below)"),
        };

        let mut out = format!(
            "{} {} — {}:{}-{}{others}",
            def.kind, def.name, hit.file, def.start, def.end
        );
        out.push('\n');
        for number in def.start..=end {
            out.push_str(&format!("  {number}|{}\n", lines.get(number - 1)?));
        }

        if def.end > end {
            out.push_str(&format!(
                "  rest: {} context {}:{}-{}\n",
                crate::commands::setup::spec::launcher(),
                hit.file,
                end + 1,
                def.end
            ));
        }
        Some(out)
    })
}
