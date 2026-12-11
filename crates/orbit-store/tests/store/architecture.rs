use std::any::TypeId;
use std::fs;
use std::path::{Path, PathBuf};

use orbit_store::clickhouse::ClickHouseDatabase;
use orbit_store::ports::clock::{Clock, SystemClock};
use orbit_store::ports::database::SqlDatabase;
use orbit_store::protocol::parse::ParsedStepName;
use orbit_store::protocol::plan::{FailureDecision, PlanAction};
use orbit_store::protocol::sql_rules::ParsedStatement;
use orbit_store::testkit::{FakeClock, MemoryDatabase};
use orbit_store::{
    BinaryVersion, Checksum, Dialect, MigrationOutcome, MigrationRecord, MigrationStatus,
    MigrationStep, ServerVersion, SqlPolicyError, StepKind, StepSource, StepVersion, StoreBundle,
    StoreError, StoreMigrator, StoreName, StorePolicy, engine_clickhouse_bundle,
};

const MAX_AGENTS_LINES: usize = 60;
const MAX_PARAGRAPH_LINES: usize = 10;
const MAX_PARAGRAPH_STATEMENTS: usize = 5;

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn sorted_entry_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("read directory")
        .map(|entry| {
            entry
                .expect("read directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

fn collect_rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read directory") {
        let path = entry.expect("read directory entry").path();
        if path.is_dir() {
            collect_rust_files(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn extract_markdown_links(text: &str) -> Vec<&str> {
    let mut links = Vec::new();
    let mut rest = text;
    while let Some(open) = rest.find("](") {
        let after = &rest[open + 2..];
        let Some(close) = after.find(')') else {
            break;
        };
        links.push(after[..close].trim());
        rest = &after[close + 1..];
    }
    links
}

#[test]
fn top_level_source_layout_matches_the_five_layer_dag() {
    let src = crate_root().join("src");
    assert_eq!(
        sorted_entry_names(&src),
        [
            "api",
            "clickhouse",
            "lib.rs",
            "ports",
            "protocol",
            "runner",
            "testkit",
        ],
        "register every new top-level src/ module in tests/store/architecture.rs and scripts/linting/orbit-store/rules/"
    );
}

#[test]
fn agents_guide_stays_concise_and_its_relative_links_resolve() {
    let root = crate_root();
    let path = root.join("AGENTS.md");
    let raw = fs::read_to_string(&path).expect("read crates/orbit-store/AGENTS.md");
    let text = raw.trim();
    assert!(!text.is_empty(), "AGENTS.md must not be empty");

    let lines = text.lines().count();
    assert!(
        lines <= MAX_AGENTS_LINES,
        "AGENTS.md has {lines} lines (max {MAX_AGENTS_LINES}); move mechanical rules to ast-grep or clippy"
    );

    for target in extract_markdown_links(text) {
        if target.is_empty()
            || target.starts_with('#')
            || target.starts_with("http://")
            || target.starts_with("https://")
            || target.starts_with("mailto:")
        {
            continue;
        }
        let file_part = target.split('#').next().unwrap_or("");
        if file_part.is_empty() {
            continue;
        }
        let resolved = root.join(file_part);
        assert!(
            resolved.exists(),
            "AGENTS.md has broken relative link {target:?}"
        );
    }
}

#[test]
fn source_files_contain_no_ast_grep_suppression() {
    let suppression = concat!("ast-grep", "-ignore");
    let mut files = Vec::new();
    collect_rust_files(&crate_root().join("src"), &mut files);
    for path in files {
        let content = fs::read_to_string(&path).expect("read rust source file");
        assert!(
            !content.contains(suppression),
            "{} contains {suppression}, which hides architecture lint findings",
            path.display()
        );
    }
}

fn require_type<T: 'static>() -> TypeId {
    TypeId::of::<T>()
}

fn require_trait<T: ?Sized + 'static>() -> TypeId {
    TypeId::of::<T>()
}

#[test]
fn golden_architecture_spine_stays_exported_by_layer() {
    let golden_types = [
        require_type::<StoreName>(),
        require_type::<BinaryVersion>(),
        require_type::<Dialect>(),
        require_type::<StepVersion>(),
        require_type::<StepKind>(),
        require_type::<StepSource>(),
        require_type::<ParsedStepName>(),
        require_type::<ParsedStatement>(),
        require_type::<Checksum>(),
        require_type::<ServerVersion>(),
        require_type::<StorePolicy>(),
        require_type::<MigrationStatus>(),
        require_type::<MigrationStep>(),
        require_type::<StoreBundle>(),
        require_type::<MigrationRecord>(),
        require_type::<MigrationOutcome>(),
        require_type::<SqlPolicyError>(),
        require_type::<StoreError>(),
        require_type::<PlanAction>(),
        require_type::<FailureDecision>(),
        require_type::<SystemClock>(),
        require_type::<StoreMigrator>(),
        require_type::<ClickHouseDatabase>(),
        require_type::<FakeClock>(),
        require_type::<MemoryDatabase>(),
        require_trait::<dyn Clock>(),
        require_trait::<dyn SqlDatabase>(),
    ];
    let _embedded_entrypoint: fn() -> Result<StoreBundle, StoreError> = engine_clickhouse_bundle;
    assert_eq!(golden_types.len(), 27);
}

#[derive(Debug, PartialEq, Eq)]
struct DenseParagraph {
    start_line: usize,
    end_line: usize,
    statements: usize,
}

#[derive(Clone, Copy)]
struct DelimiterToken {
    kind: char,
    offset: usize,
    line: usize,
}

struct ActiveFunction {
    depth: usize,
    cursor: usize,
    statements: Vec<(usize, usize)>,
}

fn scan_delimiters(source: &str) -> Vec<DelimiterToken> {
    let bytes = source.as_bytes();
    let mut tokens = Vec::new();
    let mut index = 0;
    let mut line = 1;

    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'\n' {
            line += 1;
            index += 1;
        } else if byte == b'"' {
            skip_quoted_string(bytes, &mut index, &mut line);
        } else if byte == b'r' && starts_raw_string(bytes, index) {
            skip_raw_string(bytes, &mut index, &mut line);
        } else if byte == b'\'' {
            skip_char_literal_or_tick(bytes, &mut index);
        } else if matches!(byte, b'{' | b'}' | b'(' | b')' | b'[' | b']' | b';') {
            tokens.push(DelimiterToken {
                kind: char::from(byte),
                offset: index,
                line,
            });
            index += 1;
        } else {
            index += 1;
        }
    }

    tokens
}

fn skip_quoted_string(bytes: &[u8], index: &mut usize, line: &mut usize) {
    *index += 1;
    while *index < bytes.len() {
        if bytes[*index] == b'\\' {
            if bytes.get(*index + 1) == Some(&b'\n') {
                *line += 1;
            }
            *index += 2;
            continue;
        }
        if bytes[*index] == b'\n' {
            *line += 1;
        }
        let done = bytes[*index] == b'"';
        *index += 1;
        if done {
            return;
        }
    }
}

fn starts_raw_string(bytes: &[u8], start: usize) -> bool {
    let mut cursor = start + 1;
    while cursor < bytes.len() && bytes[cursor] == b'#' {
        cursor += 1;
    }
    cursor < bytes.len() && bytes[cursor] == b'"'
}

fn skip_raw_string(bytes: &[u8], index: &mut usize, line: &mut usize) {
    let mut cursor = *index + 1;
    let mut hashes = 0;
    while cursor < bytes.len() && bytes[cursor] == b'#' {
        hashes += 1;
        cursor += 1;
    }
    cursor += 1;

    while cursor < bytes.len() {
        if bytes[cursor] == b'\n' {
            *line += 1;
            cursor += 1;
            continue;
        }
        if bytes[cursor] == b'"' && has_closing_hashes(bytes, cursor + 1, hashes) {
            *index = cursor + 1 + hashes;
            return;
        }
        cursor += 1;
    }
    *index = bytes.len();
}

fn has_closing_hashes(bytes: &[u8], start: usize, count: usize) -> bool {
    start + count <= bytes.len() && bytes[start..start + count].iter().all(|&b| b == b'#')
}

fn skip_char_literal_or_tick(bytes: &[u8], index: &mut usize) {
    if *index + 2 < bytes.len() && bytes[*index + 1] == b'\\' {
        let mut cursor = *index + 2;
        while cursor < bytes.len() {
            let done = bytes[cursor] == b'\'';
            cursor += 1;
            if done {
                *index = cursor;
                return;
            }
        }
    }
    if *index + 2 < bytes.len() && bytes[*index + 2] == b'\'' {
        *index += 3;
        return;
    }
    *index += 1;
}

fn header_declares_fn(header: &str) -> bool {
    let mut words = header.split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_');
    while let Some(word) = words.next() {
        if word == "fn" {
            return words.any(|next| !next.is_empty());
        }
    }
    false
}

fn line_of_offset(source: &str, offset: usize) -> usize {
    source[..offset].bytes().filter(|&b| b == b'\n').count() + 1
}

fn first_nonblank_line(source: &str, start: usize, end: usize) -> usize {
    let chunk = &source[start..end];
    let trim_offset = chunk
        .find(|ch: char| !ch.is_ascii_whitespace())
        .unwrap_or(chunk.len());
    line_of_offset(source, start + trim_offset)
}

fn last_nonblank_line(source: &str, start: usize, end: usize) -> usize {
    let trimmed = source[start..end].trim_end();
    line_of_offset(source, start + trimmed.len().saturating_sub(1))
}

fn rest_continues_statement(rest: &str) -> bool {
    let trimmed = rest.trim_start();
    trimmed.starts_with("else")
        || trimmed.starts_with(';')
        || trimmed.starts_with('.')
        || trimmed.starts_with(',')
        || trimmed.starts_with(')')
}

fn collect_dense_paragraphs(statements: &[(usize, usize)], out: &mut Vec<DenseParagraph>) {
    let Some(&(mut start_line, mut end_line)) = statements.first() else {
        return;
    };
    let mut count = 1usize;

    for &(next_start, next_end) in &statements[1..] {
        if next_start <= end_line + 1 {
            end_line = end_line.max(next_end);
            count += 1;
            continue;
        }
        record_if_dense(start_line, end_line, count, out);
        start_line = next_start;
        end_line = next_end;
        count = 1;
    }
    record_if_dense(start_line, end_line, count, out);
}

fn record_if_dense(
    start_line: usize,
    end_line: usize,
    statements: usize,
    out: &mut Vec<DenseParagraph>,
) {
    let lines = end_line - start_line + 1;
    if statements >= 2 && (lines > MAX_PARAGRAPH_LINES || statements > MAX_PARAGRAPH_STATEMENTS) {
        out.push(DenseParagraph {
            start_line,
            end_line,
            statements,
        });
    }
}

fn find_dense_paragraphs(source: &str) -> Vec<DenseParagraph> {
    let tokens = scan_delimiters(source);
    let mut findings = Vec::new();
    let mut active: Option<ActiveFunction> = None;
    let mut brace_depth = 0usize;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut last_delim = 0usize;

    for token in tokens {
        match token.kind {
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            '{' => {
                let header = &source[last_delim..token.offset];
                brace_depth += 1;
                if active.is_none()
                    && paren_depth == 0
                    && bracket_depth == 0
                    && header_declares_fn(header)
                {
                    active = Some(ActiveFunction {
                        depth: brace_depth,
                        cursor: token.offset + 1,
                        statements: Vec::new(),
                    });
                }
                last_delim = token.offset + 1;
            }
            '}' => {
                if let Some(current) = active.as_mut() {
                    if brace_depth == current.depth {
                        let tail = &source[current.cursor..token.offset];
                        if !tail.trim().is_empty() {
                            let start = first_nonblank_line(source, current.cursor, token.offset);
                            let end = last_nonblank_line(source, current.cursor, token.offset);
                            current.statements.push((start, end));
                        }
                        collect_dense_paragraphs(&current.statements, &mut findings);
                        active = None;
                    } else if brace_depth == current.depth + 1
                        && paren_depth == 0
                        && bracket_depth == 0
                        && !rest_continues_statement(&source[token.offset + 1..])
                    {
                        let start = first_nonblank_line(source, current.cursor, token.offset + 1);
                        current.statements.push((start, token.line));
                        current.cursor = token.offset + 1;
                    }
                }
                brace_depth = brace_depth.saturating_sub(1);
                last_delim = token.offset + 1;
            }
            ';' => {
                if let Some(current) = active.as_mut()
                    && brace_depth == current.depth
                    && paren_depth == 0
                    && bracket_depth == 0
                {
                    let start = first_nonblank_line(source, current.cursor, token.offset + 1);
                    current.statements.push((start, token.line));
                    current.cursor = token.offset + 1;
                }
                last_delim = token.offset + 1;
            }
            _ => {}
        }
    }

    findings
}

#[test]
fn breathing_check_catches_dense_paragraphs_and_allows_spaced_or_single_statements() {
    let dense = r#"
fn check_version() -> Result<(), ()> {
    let raw_version = self
        .database
        .server_version()
        .await
        .map_err(StoreError::Database)?;
    let current = parse_server_version(&raw_version)?;
    check_minimum_version(current, bundle.minimum_server_version)?;
    let version_text = current.to_string();
    info!(
        version = version_text.as_str(),
        "ready"
    );
    Ok(())
}
"#;
    assert_eq!(find_dense_paragraphs(dense).len(), 1);

    let spaced = r#"
fn check_version() -> Result<(), ()> {
    let raw_version = self
        .database
        .server_version()
        .await
        .map_err(StoreError::Database)?;
    let current = parse_server_version(&raw_version)?;
    check_minimum_version(current, bundle.minimum_server_version)?;

    let version_text = current.to_string();
    info!(
        version = version_text.as_str(),
        "ready"
    );

    Ok(())
}
"#;
    assert!(find_dense_paragraphs(spaced).is_empty());

    let single_long_statement = r#"
fn record_row() {
    self.client
        .query(SQL)
        .bind(a)
        .bind(b)
        .bind(c)
        .bind(d)
        .bind(e)
        .bind(f)
        .bind(g)
        .bind(h)
        .execute();
}
"#;
    assert!(find_dense_paragraphs(single_long_statement).is_empty());
}

#[test]
fn function_bodies_group_statements_into_breathing_paragraphs() {
    let src = crate_root().join("src");
    let mut files = Vec::new();
    collect_rust_files(&src, &mut files);
    files.sort();

    let mut violations = Vec::new();
    for path in files {
        if path
            .components()
            .any(|component| component.as_os_str() == "testkit")
        {
            continue;
        }
        let content = fs::read_to_string(&path).expect("read rust source file");
        let relative = path.strip_prefix(&src).expect("relative path");
        for finding in find_dense_paragraphs(&content) {
            violations.push(format!(
                "src/{}:{}-{} ({} statements across {} lines)",
                relative.display(),
                finding.start_line,
                finding.end_line,
                finding.statements,
                finding.end_line - finding.start_line + 1,
            ));
        }
    }

    assert!(
        violations.is_empty(),
        "separate logical phases inside function bodies with blank lines (max {MAX_PARAGRAPH_LINES} lines and {MAX_PARAGRAPH_STATEMENTS} statements per contiguous paragraph):\n{}",
        violations.join("\n")
    );
}
