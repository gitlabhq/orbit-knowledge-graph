use std::sync::LazyLock;

use super::client::OrbitClient;
use super::error::{EXIT_GENERIC, EXIT_UNAVAILABLE, RemoteError};

pub(crate) async fn fetch(client: OrbitClient, tokens: &[String]) -> Result<Vec<u8>, RemoteError> {
    let tasks: Vec<_> = tokens
        .iter()
        .map(|token| {
            let (client, token) = (client.clone(), token.clone());
            let expand = expandable(&token);
            tokio::spawn(async move { request(client, token, "llm", expand).await })
        })
        .collect();
    let mut out = Vec::new();
    for task in tasks {
        let mut body = task
            .await
            .map_err(|error| RemoteError::new(EXIT_GENERIC, error.to_string()))??;
        if !body.ends_with(b"\n") {
            body.push(b'\n');
        }
        out.extend(body);
    }
    Ok(out)
}

fn expandable(token: &str) -> bool {
    !token.starts_with("Pipeline[") && !token.contains('@')
}

pub(crate) async fn fetch_entity(
    client: &OrbitClient,
    token: &str,
) -> Result<serde_json::Value, RemoteError> {
    let body = request(client.clone(), token.to_string(), "raw", false).await?;
    let response: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|error| RemoteError::new(EXIT_GENERIC, format!("unreadable response: {error}")))?;
    Ok(response["entities"][0].clone())
}

async fn request(
    client: OrbitClient,
    token: String,
    format: &str,
    expand: bool,
) -> Result<Vec<u8>, RemoteError> {
    let body = serde_json::to_vec(&serde_json::json!({
        "tokens": [token],
        "response_format": format,
        "expand": expand,
    }))
    .map_err(|error| RemoteError::new(EXIT_GENERIC, error.to_string()))?;
    client
        .post_context(body)
        .await
        .map_err(|error| match error.exit_code {
            EXIT_UNAVAILABLE => RemoteError::new(
                EXIT_UNAVAILABLE,
                "Orbit context endpoint not available\n\n\
                 `POST /api/v4/orbit/context` returned 404. This GitLab instance may not\n\
                 serve entity context yet, or Orbit is not enabled for you.",
            ),
            _ => error,
        })
}

fn strip_html_comments(text: &str) -> String {
    #[derive(PartialEq)]
    enum Block {
        Other,
        Discussions,
        Verbatim,
    }
    let mut out = String::with_capacity(text.len());
    let (mut in_comment, mut fenced, mut blank) = (false, false, false);
    let mut block = Block::Other;
    for line in text.lines() {
        let indent = line.len() - line.trim_start().len();
        let header = indent <= 2 && !line.trim().is_empty();
        if header {
            block = match line.trim_start() {
                rest if rest.starts_with("discussions[") => Block::Discussions,
                rest if rest.starts_with("changed_files[") => Block::Verbatim,
                rest if rest.starts_with("failed_jobs[") => Block::Verbatim,
                _ => Block::Other,
            };
        } else if block == Block::Verbatim {
            out.push_str(line.trim_end());
            out.push('\n');
            continue;
        }
        let body_indent = match block {
            Block::Discussions => 6,
            Block::Other | Block::Verbatim => 4,
        };
        let left_block = !line.trim().is_empty() && indent < body_indent;
        if left_block {
            (in_comment, fenced) = (false, false);
        }
        if !in_comment && line.trim_start().starts_with("```") {
            fenced = !fenced;
        }
        let (mut kept, mut touched, mut rest) = (String::new(), in_comment, line);
        match fenced {
            true => kept.push_str(line),
            false => loop {
                match in_comment {
                    true => match rest.find("-->") {
                        Some(at) => (rest, in_comment) = (&rest[at + 3..], false),
                        None => break,
                    },
                    false => match rest.find("<!--") {
                        Some(at)
                            if (kept.matches('`').count() + rest[..at].matches('`').count())
                                % 2
                                == 1
                                && rest[at + 4..].contains('`') =>
                        {
                            kept.push_str(&rest[..at + 4]);
                            rest = &rest[at + 4..];
                        }
                        Some(at) => {
                            kept.push_str(&rest[..at]);
                            (rest, in_comment, touched) = (&rest[at + 4..], true, true);
                        }
                        None => {
                            kept.push_str(rest);
                            break;
                        }
                    },
                }
            },
        }
        let empty = kept.trim().is_empty();
        if empty && (touched || blank) {
            continue;
        }
        blank = empty;
        out.push_str(kept.trim_end());
        out.push('\n');
    }
    out
}

static EMPTY_GRAPH: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(r"(?m)^graph:\nquery_type: \S+\npagination:\n(?:  .*\n)*")
        .expect("valid pattern")
});

pub(crate) fn tidy(text: &str, drop_failed_jobs: bool) -> String {
    let text = strip_html_comments(text);
    let mut out = String::with_capacity(text.len());
    let mut in_failed_jobs = false;
    for line in text.lines() {
        let indent = line.len() - line.trim_start().len();
        if in_failed_jobs && (indent > 2 || line.trim().is_empty()) {
            continue;
        }
        in_failed_jobs = false;
        if line.starts_with("orbit_context version=") {
            continue;
        }
        if drop_failed_jobs && indent == 2 && line[indent..].starts_with("failed_jobs[") {
            in_failed_jobs = true;
            continue;
        }
        out.push_str(line);
        out.push('\n');
    }
    EMPTY_GRAPH.replace_all(&out, "").into_owned()
}

pub(crate) fn shorten(text: &str, project: &str) -> String {
    text.replace(&format!("mr:{project}!"), "mr:")
        .replace(&format!("issue:{project}#"), "issue:")
}

const COMPACT_DESCRIPTION_LINES: usize = 30;
const COMPACT_NOTES: usize = 15;
const COMPACT_NOTE_LINES: usize = 10;
const CUT: &str = "... (trimmed)";

pub(crate) fn compact(text: &str) -> (String, bool) {
    #[derive(PartialEq)]
    enum Block {
        Other,
        Description,
        Discussions,
        ChangedFiles,
    }
    let mut out = String::with_capacity(text.len());
    let (mut block, mut kept, mut notes, mut trimmed) = (Block::Other, 0, 0, false);
    let mut last_kept = true;
    for line in text.lines() {
        let indent = line.len() - line.trim_start().len();
        let header = indent <= 2 && !line.trim().is_empty();
        if header {
            block = match line.trim_start() {
                "description:" => Block::Description,
                rest if rest.starts_with("discussions[") => Block::Discussions,
                rest if rest.starts_with("changed_files[") => Block::ChangedFiles,
                _ => Block::Other,
            };
            (kept, notes) = (0, 0);
        } else if block == Block::Discussions && indent == 4 {
            notes += 1;
            kept = 0;
        }
        let keep = match block {
            _ if header => true,
            Block::Other => true,
            Block::ChangedFiles => indent <= 4,
            Block::Description => {
                kept += 1;
                kept <= COMPACT_DESCRIPTION_LINES
            }
            Block::Discussions if indent == 4 => notes <= COMPACT_NOTES,
            Block::Discussions => {
                kept += 1;
                notes <= COMPACT_NOTES && kept <= COMPACT_NOTE_LINES
            }
        };
        trimmed |= !keep;
        if keep {
            out.push_str(line);
            out.push('\n');
        } else if last_kept && block != Block::ChangedFiles {
            out.push_str(&format!("{:indent$}{CUT}\n", ""));
        }
        last_kept = keep;
    }
    (out, trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_types_with_a_graph_expansion_ask_for_one() {
        assert!(expandable("g/p!42"));
        assert!(expandable("Job[9]"));
        assert!(!expandable("Pipeline[7]"));
        assert!(!expandable("g/p@main"));
    }

    #[test]
    fn tidy_drops_html_comments_outside_code_fences() {
        let text = "  description:\n    Fixes a crash.\n    <!--\n    Thanks for your contribution!\n    -->\n    \n    \n    \
                    <!-- gh-issue-number: gh-1 -->\n    * Issue: gh-1 <!-- bot --> done\n    ```html\n    <!-- kept -->\n    ```\n";
        assert_eq!(
            tidy(text, false),
            "  description:\n    Fixes a crash.\n\n    * Issue: gh-1  done\n    ```html\n    <!-- kept -->\n    ```\n"
        );
    }

    #[test]
    fn tidy_keeps_later_notes_after_an_unclosed_comment_or_fence() {
        let text = "  description:\n    <!-- unclosed\n    hidden\n  discussions[3]:\n    @a 2026-10-01:\n      `<!--` opens <!-- a comment\n    \
                    @b 2026-10-02 [unresolved] a.rs:5:\n      ```rust\n      fn cut() {\n    \
                    @c 2026-10-03 [unresolved] b.rs:7:\n      fix <!-- this --> too\n";
        assert_eq!(
            tidy(text, false),
            "  description:\n  discussions[3]:\n    @a 2026-10-01:\n      `<!--` opens\n    \
             @b 2026-10-02 [unresolved] a.rs:5:\n      ```rust\n      fn cut() {\n    \
             @c 2026-10-03 [unresolved] b.rs:7:\n      fix  too\n"
        );
    }

    #[test]
    fn tidy_keeps_inline_code_comment_openers_and_drops_real_comments() {
        let text = "  discussions[1]:\n    @a 2026-10-01:\n      keep <!-- before ` --> `<!--` and <!-- after --> this\n";
        assert_eq!(
            tidy(text, false),
            "  discussions[1]:\n    @a 2026-10-01:\n      keep  `<!--` and  this\n"
        );
    }

    #[test]
    fn tidy_drops_an_unclosed_comment_after_an_unmatched_backtick() {
        let text = "  description:\n    see ` <!--\n    hidden\n    -->\n    done\n";
        assert_eq!(tidy(text, false), "  description:\n    see `\n    done\n");
    }

    #[test]
    fn strip_html_comments_ignores_backticks_before_a_multiline_comment_closes() {
        assert_eq!(
            strip_html_comments(
                "  description:\n    <!--\n    ` --> `<!--` and <!-- after --> this\n"
            ),
            "  description:\n `<!--` and  this\n"
        );
    }

    #[test]
    fn tidy_keeps_a_comment_line_inside_a_fence_indented_past_the_description() {
        let text = "  description:\n    Example:\n      ```html\n    <!-- code sample -->\n      ```\n    \
                    <!-- real comment -->\n    Done.\n";
        assert_eq!(
            tidy(text, false),
            "  description:\n    Example:\n      ```html\n    <!-- code sample -->\n      ```\n    Done.\n"
        );
    }

    #[test]
    fn tidy_passes_diff_and_job_log_lines_through_unchanged() {
        let text = "  changed_files[1]:\n    M a.html @ 2\n      | @@ -1 +1,2 @@\n      | +<!-- open\n      | +<p>kept</p>\n  \
                    failed_jobs[1]:\n    lint url\n      | <!-- x --> error\n  \
                    discussions[1]:\n    @a 2026-10-01:\n      looks good\n";
        assert_eq!(tidy(text, false), text);
    }

    #[test]
    fn compact_marks_each_cut_where_it_happens() {
        let mut text = String::from(
            "- g/p!1 found=true\n  changed_files[1]:\n    M a.rs @ 2\n      | @@ -2 +2 @@\n      | -x\n",
        );
        text.push_str("  discussions[17]:\n    @ann 2026-10-01:\n");
        for line in 0..12 {
            text.push_str(&format!("      line {line}\n"));
        }
        for note in 1..17 {
            text.push_str(&format!(
                "    @bo 2026-10-0{}:\n      short\n",
                note % 9 + 1
            ));
        }
        let (out, trimmed) = compact(&text);
        assert!(trimmed);
        assert!(
            out.contains("    M a.rs @ 2\n  discussions[17]:\n"),
            "{out}"
        );
        assert!(
            out.contains("      line 9\n      ... (trimmed)\n    @bo"),
            "{out}"
        );
        assert!(out.ends_with("      short\n    ... (trimmed)\n"), "{out}");
        assert_eq!(out.matches("... (trimmed)").count(), 2, "{out}");
    }

    #[test]
    fn tidy_drops_empty_graphs_timestamps_and_repeated_failed_jobs() {
        let text = "orbit_context version=1.1.0 entities=1\n- mr:1 found=true\n  failed_jobs[1]:\n    lint url\n\
                    graph:\nquery_type: neighbors\nnodes:\n  x\npagination:\n  truncated: false\n- issue:2 found=true\n\
                    graph:\nquery_type: neighbors\npagination:\n  has_more: false\n  truncated: false\n";
        assert_eq!(
            tidy(text, true),
            "- mr:1 found=true\ngraph:\nquery_type: neighbors\nnodes:\n  x\npagination:\n  truncated: false\n\
             - issue:2 found=true\n"
        );
    }
}
