use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use anyhow::Result;
use grep_matcher::Matcher;

use super::{Options, Output};

use super::rank::{is_code, is_test, names, ranked};
use super::scan::Hit;
use super::term::{Term, matcher};

const ANNOTATION: &str = "  » ";
const LOOKUP_MAX_DEFINITIONS: usize = 3;
const LOOKUP_LINES: usize = 80;
const TEST_MARK: &str = " [test]";
const MAX_LINES: usize = 200;
const CAPPED_DIRECTORIES: usize = 3;

fn annotation(hit: &Hit) -> String {
    let label = match (&hit.def, hit.imports.is_empty()) {
        (Some(def), _) => Some(match &def.owner {
            Some(owner) => format!("{owner}::{}", def.name),
            None => def.name.clone(),
        }),
        (None, false) => Some(format!("imports {}", hit.imports.join(", "))),
        (None, true) => None,
    };
    let mark = if hit.in_tests { TEST_MARK } else { "" };
    match label {
        Some(label) => format!("{ANNOTATION}{label}{mark}"),
        None if hit.in_tests => format!("{ANNOTATION}{}", mark.trim_start()),
        None => String::new(),
    }
}

fn capped_note(rest: &[&Hit]) -> String {
    let mut by_dir: BTreeMap<&str, usize> = BTreeMap::new();
    let mut files: BTreeSet<&str> = BTreeSet::new();
    for hit in rest {
        files.insert(hit.file.as_str());
        let dir = hit.file.rsplit_once('/').map_or(".", |(dir, _)| dir);
        *by_dir.entry(dir).or_default() += 1;
    }
    let mut dirs: Vec<(&str, usize)> = by_dir.into_iter().collect();
    dirs.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    let most: Vec<String> = dirs
        .iter()
        .take(CAPPED_DIRECTORIES)
        .map(|(dir, count)| format!("{dir}/ {count}"))
        .collect();
    format!(
        "output capped at {MAX_LINES} matching lines; {} more in {} files, most in {}; \
         narrow with a path, -g, -t, or def:, or list files with -l",
        rest.len(),
        files.len(),
        most.join(", ")
    )
}

fn defined(hits: &[&Hit]) -> String {
    let mut labels: Vec<String> = Vec::new();
    for def in hits.iter().filter_map(|h| h.def.as_ref()) {
        let label = format!("{} {}", def.kind, def.name);
        if !labels.contains(&label) {
            labels.push(label);
        }
    }
    match labels.is_empty() {
        true => String::new(),
        false => format!(" │ {}", labels.join(", ")),
    }
}

pub(super) fn render(
    hits: &[Hit],
    alternatives: &[Term],
    options: &Options,
    lookup: Option<&str>,
    notes: &mut Vec<String>,
) -> Result<String> {
    let rows = ranked(hits, alternatives, options.output == Output::Lines);
    let mut out = String::new();
    let matched = |list: &[&Hit]| list.iter().filter(|h| !h.context).count();
    match options.output {
        Output::Quiet | Output::FilesWithout | Output::FileList => return Ok(out),
        Output::Files => {
            let end = if options.null { '\0' } else { '\n' };
            for (file, _) in &rows {
                out.push_str(&format!("{file}{end}"));
            }
            return Ok(out);
        }
        Output::Count => {
            for (file, list) in &rows {
                out.push_str(&format!("{file}:{}\n", matched(list)));
            }
            return Ok(out);
        }
        Output::FileRows => {
            for (file, list) in &rows {
                out.push_str(&format!("{file}:{}{}\n", matched(list), defined(list)));
            }
            return Ok(out);
        }
        Output::Directories => {
            let mut dirs: std::collections::BTreeMap<&str, (usize, usize)> = Default::default();
            for (file, list) in &rows {
                let dir = file.rsplit_once('/').map_or(".", |(dir, _)| dir);
                let entry = dirs.entry(dir).or_default();
                *entry = (entry.0 + 1, entry.1 + matched(list));
            }
            for (dir, (files, lines)) in dirs {
                out.push_str(&format!("{dir}/ {files} files, {lines} lines\n"));
            }
            return Ok(out);
        }
        Output::Lines => {}
    }
    let shown: Vec<&Hit> = rows
        .iter()
        .flat_map(|(_, list)| list.iter().copied())
        .filter(|h| !h.context)
        .collect();
    if alternatives.len() > 1 && !shown.is_empty() && !options.invert {
        let mut missing = Vec::new();
        for term in alternatives {
            let only = matcher(std::slice::from_ref(term), options)?;
            if !shown
                .iter()
                .any(|h| only.is_match(h.text.as_bytes()).unwrap_or(false))
            {
                missing.push(term.raw.as_str());
            }
        }
        if !missing.is_empty() {
            notes.push(format!("no matches for {}", missing.join(", ")));
        }
    }
    if let Some(body) = lookup {
        out.push_str(body);
        out.push('\n');
    }
    let context = options.before > 0 || options.after > 0;
    let only = match options.only_matching {
        true => Some(matcher(alternatives, options)?),
        false => None,
    };
    let lines: Vec<&Hit> = rows
        .iter()
        .flat_map(|(_, list)| list.iter().copied())
        .collect();
    let mut printed = 0;
    let mut previous: Option<&Hit> = None;
    for (index, hit) in lines.iter().enumerate() {
        if printed == MAX_LINES && !hit.context {
            let rest: Vec<&Hit> = lines[index..]
                .iter()
                .copied()
                .filter(|h| !h.context)
                .collect();
            notes.push(capped_note(&rest));
            break;
        }
        let gap = previous.is_some_and(|last| last.file != hit.file || hit.line > last.line + 1);
        if context && gap {
            out.push_str("--\n");
        }
        previous = Some(hit);
        let text = match options.max_columns.is_some_and(|max| hit.text.len() > max) {
            true => "[Omitted long line]",
            false => hit.text.as_str(),
        };
        printed += usize::from(!hit.context);
        if let Some(only) = &only {
            if !hit.context {
                only.find_iter(hit.text.as_bytes(), |found| {
                    out.push_str(&format!(
                        "{}:{}:{}\n",
                        hit.file,
                        hit.line,
                        &hit.text[found.start()..found.end()]
                    ));
                    true
                })?;
            }
            continue;
        }
        let (sep, note) = match hit.context {
            true => ('-', String::new()),
            false => (':', annotation(hit)),
        };
        out.push_str(&format!("{}{sep}{}{sep}{text}{note}\n", hit.file, hit.line));
    }
    Ok(out)
}

pub(super) fn lookup(
    repo: &Path,
    hits: &[Hit],
    alternatives: &[Term],
    options: &Options,
) -> Option<String> {
    if options.invert || options.output != Output::Lines || options.before > 0 || options.after > 0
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

#[cfg(test)]
mod tests {
    use super::super::defs::Def;
    use super::*;

    fn hit(file: &str, line: usize, text: &str, def: Option<(&str, usize, usize)>) -> Hit {
        let def = def.map(|(name, start, end)| Def {
            name: name.into(),
            start,
            end,
            id: start as i64,
            kind: "Function".into(),
            owner: None,
        });
        Hit {
            file: file.into(),
            line,
            text: text.into(),
            def,
            imports: Vec::new(),
            in_tests: false,
            context: false,
        }
    }

    fn show(hits: &[Hit], terms: &[Term], options: &Options) -> String {
        render(hits, terms, options, None, &mut Vec::new()).unwrap()
    }

    fn notes(hits: &[Hit], terms: &[Term], options: &Options) -> Vec<String> {
        let mut notes = Vec::new();
        render(hits, terms, options, None, &mut notes).unwrap();
        notes
    }

    fn lines() -> Options {
        Options::default()
    }

    #[test]
    fn each_match_is_one_rg_line_with_its_definition_after_it() {
        let mut import = hit("src/a.rs", 1, "use go::{", None);
        import.imports = vec!["go (go::go) → src/go.rs:4".into()];
        let mut method = hit("src/a.rs", 12, "go();", Some(("walk", 11, 14)));
        if let Some(def) = method.def.as_mut() {
            def.owner = Some("Walker".into());
        }
        let hits = [
            hit("data.json", 1, "\"go\": 0,", None),
            import,
            hit("src/a.rs", 3, "go();", Some(("run", 3, 9))),
            method,
            hit("src/a.rs", 20, "go();", None),
        ];
        let terms = [Term::parse("go"), Term::parse("nope")];
        assert_eq!(notes(&hits, &terms, &lines()), ["no matches for nope"]);
        assert_eq!(
            show(&hits, &terms, &lines()),
            "src/a.rs:1:use go::{  » imports go (go::go) → src/go.rs:4
src/a.rs:3:go();  » run
src/a.rs:12:go();  » Walker::walk
src/a.rs:20:go();
data.json:1:\"go\": 0,
"
        );
        let count = Options {
            output: Output::Count,
            ..Options::default()
        };
        assert_eq!(show(&hits, &terms, &count), "src/a.rs:4\ndata.json:1\n");
    }

    #[test]
    fn test_code_is_marked_on_each_of_its_lines() {
        let mut helper = hit("src/a.rs", 5, "go();", Some(("helper", 4, 6)));
        helper.in_tests = true;
        let mut case = hit("tests/a_test.rs", 1, "go();", None);
        case.in_tests = true;
        let hits = [
            hit("src/a.rs", 2, "go();", Some(("run", 1, 3))),
            helper,
            case,
        ];
        assert_eq!(
            show(&hits, &[Term::parse("go")], &lines()),
            "src/a.rs:2:go();  » run
src/a.rs:5:go();  » helper [test]
tests/a_test.rs:1:go();  » [test]
"
        );
    }

    #[test]
    fn context_lines_use_rg_separators() {
        let mut before = hit("src/a.rs", 1, "let x = 1;", Some(("run", 1, 9)));
        before.context = true;
        let hits = [
            before,
            hit("src/a.rs", 2, "go();", Some(("run", 1, 9))),
            hit("src/b.rs", 7, "go();", None),
        ];
        let options = Options {
            before: 1,
            ..Options::default()
        };
        assert_eq!(
            show(&hits, &[Term::parse("go")], &options),
            "src/a.rs-1-let x = 1;\nsrc/a.rs:2:go();  » run\n--\nsrc/b.rs:7:go();\n"
        );
    }

    #[test]
    fn line_output_stops_after_the_cap_and_says_where_the_rest_is() {
        let hits: Vec<Hit> = (0..MAX_LINES + 10)
            .map(|n| hit(&format!("src/m{}/f{n:03}.rs", n % 2), 1, "go();", None))
            .collect();
        let out = show(&hits, &[Term::parse("go")], &lines());
        assert_eq!(out.lines().count(), MAX_LINES);
        assert_eq!(
            notes(&hits, &[Term::parse("go")], &lines()),
            [
                "output capped at 200 matching lines; 10 more in 10 files, most in src/m0/ 5, \
              src/m1/ 5; narrow with a path, -g, -t, or def:, or list files with -l"
            ]
        );
    }
}
