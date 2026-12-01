use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use super::scan::Hit;
use super::{Options, Output};

const WHOLE_FUNCTION_LINES: usize = 60;
const LINES_AROUND_MATCH: usize = 10;
const MAX_FUNCTIONS: usize = 10;
const HINT_MAX_MATCHES: usize = 10;

pub(super) fn expand(repo: &Path, hits: &mut Vec<Hit>, notes: &mut Vec<String>) {
    let mut wanted: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    let mut functions = HashSet::new();
    let mut skipped = 0;

    for hit in hits.iter().filter(|hit| !hit.context) {
        let Some(def) = &hit.def else {
            continue;
        };
        if functions.len() == MAX_FUNCTIONS && !functions.contains(&def.id) {
            skipped += 1;
            continue;
        }
        functions.insert(def.id);

        let lines = wanted.entry(hit.file.clone()).or_default();
        lines.insert(def.start);
        match def.end - def.start < WHOLE_FUNCTION_LINES {
            true => lines.extend(def.start..=def.end),
            false => lines.extend(
                hit.line.saturating_sub(LINES_AROUND_MATCH).max(def.start)
                    ..=(hit.line + LINES_AROUND_MATCH).min(def.end),
            ),
        }
    }

    let shown: HashSet<(String, usize)> = hits
        .iter()
        .map(|hit| (hit.file.clone(), hit.line))
        .collect();
    for (file, lines) in wanted {
        let Ok(content) = std::fs::read_to_string(repo.join(&file)) else {
            continue;
        };
        let source: Vec<&str> = content.lines().collect();

        for line in lines {
            let Some(text) = source.get(line.wrapping_sub(1)) else {
                continue;
            };
            if shown.contains(&(file.clone(), line)) {
                continue;
            }
            hits.push(Hit {
                file: file.clone(),
                line,
                text: text.to_string(),
                def: None,
                imports: Vec::new(),
                calls: Vec::new(),
                in_tests: false,
                context: true,
            });
        }
    }
    hits.sort_by(|a, b| a.file.cmp(&b.file).then(a.line.cmp(&b.line)));

    if skipped > 0 {
        notes.push(format!(
            "function context shown for the first {MAX_FUNCTIONS} functions; \
             {skipped} more matches show the line only; narrow with a path or def:"
        ));
    }
}

pub(super) fn hint(hits: &[Hit], options: &Options) -> Option<String> {
    let plain = options.output == Output::Lines
        && options.before == 0
        && options.after == 0
        && !options.only_matching
        && !options.invert;
    let matched: Vec<&Hit> = hits.iter().filter(|hit| !hit.context).collect();
    let few = (1..=HINT_MAX_MATCHES).contains(&matched.len());
    let in_functions = matched.iter().any(|hit| hit.def.is_some());

    (plain && few && in_functions)
        .then(|| "add -W to print the function around each match, instead of sed -n".to_string())
}
