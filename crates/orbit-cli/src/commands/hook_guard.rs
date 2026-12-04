use std::io::Read;
use std::path::PathBuf;

use clap::ValueEnum;
use serde_json::{Value, json};

use crate::commands::setup::spec;

#[derive(ValueEnum, Clone, Copy, Debug)]
pub(crate) enum Kind {
    Search,
    Read,
    Instructions,
}

const COMMAND_WRAPPERS: &[&str] = &[
    "command", "env", "git", "nice", "nohup", "sudo", "time", "timeout", "xargs",
];

pub(crate) fn run(kind: Kind, gitlab: bool, no_gitlab: bool) -> bool {
    if matches!(kind, Kind::Instructions) {
        println!("{}", spec::instructions_text(gitlab, no_gitlab));
        return false;
    }
    let mut input = String::new();
    if std::io::stdin().read_to_string(&mut input).is_err() || !local_graph_exists() {
        return false;
    }
    let Ok(call) = serde_json::from_str::<Value>(&input) else {
        return false;
    };
    respond(kind, &call, gitlab)
        .inspect(|response| println!("{response}"))
        .is_some()
}

fn nudge(text: &str) -> Value {
    json!({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "additionalContext": text,
        }
    })
}

fn respond(kind: Kind, call: &Value, gitlab: bool) -> Option<Value> {
    let reads_gitlab = matches!(kind, Kind::Search) && gitlab && reads_gitlab_with_glab(call);
    reads_gitlab.then(|| nudge(spec::gitlab_nudge_text()))
}

const GLAB_READ_GROUPS: &[&str] = &["mr", "issue", "ci", "pipeline", "job", "incident", "epic"];
const GLAB_READ_VERBS: &[&str] = &["view", "list", "ls", "diff", "trace", "status", "search"];
const GLAB_API_FIELD_FLAGS: &[&str] = &["-f", "-F", "--field", "--raw-field", "--input"];

fn reads_gitlab_with_glab(call: &Value) -> bool {
    let tool_input = call.get("tool_input").unwrap_or(call);
    let command = tool_input
        .get("command")
        .and_then(Value::as_str)
        .unwrap_or("");
    segments(command).iter().any(|words| {
        let mut words = words.iter().map(String::as_str).skip_while(|w| {
            w.starts_with('-')
                || w.contains('=')
                || w.parse::<f64>().is_ok()
                || COMMAND_WRAPPERS.contains(&program(w))
        });
        words.next().map(program) == Some("glab") && glab_reads(&words.collect::<Vec<_>>())
    })
}

fn glab_reads(args: &[&str]) -> bool {
    match args {
        ["api", rest @ ..] => {
            let fields = rest.iter().any(|arg| {
                GLAB_API_FIELD_FLAGS.contains(arg)
                    || GLAB_API_FIELD_FLAGS
                        .iter()
                        .any(|flag| flag.starts_with("--") && arg.starts_with(&format!("{flag}=")))
            });
            let method = rest
                .iter()
                .position(|arg| matches!(*arg, "-X" | "--method"))
                .and_then(|index| rest.get(index + 1).copied())
                .or_else(|| rest.iter().find_map(|arg| arg.strip_prefix("--method=")));
            !fields
                && method.is_none_or(|method| method.eq_ignore_ascii_case("GET"))
                && !rest.iter().any(|arg| arg.contains("mutation"))
        }
        [group, verb, ..] => GLAB_READ_GROUPS.contains(group) && GLAB_READ_VERBS.contains(verb),
        _ => false,
    }
}

fn local_graph_exists() -> bool {
    let root = match std::env::var("ORBIT_DATA_DIR") {
        Ok(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ => match dirs::home_dir() {
            Some(home) => home.join(".gitlab").join("orbit"),
            None => return false,
        },
    };
    root.join("local/manifest.duckdb").is_file()
}

fn segments(command: &str) -> Vec<Vec<String>> {
    let mut segments = Vec::new();
    let (mut words, mut word, mut started) = (Vec::new(), String::new(), false);
    let mut quote = None;
    let mut chars = command.chars().peekable();
    let finish = |words: &mut Vec<String>, word: &mut String, started: &mut bool| {
        if *started {
            words.push(std::mem::take(word));
            *started = false;
        }
    };
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some('"'), '\\') => word.extend(chars.next()),
            (Some(_), c) => word.push(c),
            (None, '\'' | '"') => (quote, started) = (Some(c), true),
            (None, '\\') => {
                word.extend(chars.next());
                started = true;
            }
            (None, '>' | '<') => {
                if !word.is_empty() && word.chars().all(|d| d.is_ascii_digit()) {
                    word.clear();
                    started = false;
                } else {
                    finish(&mut words, &mut word, &mut started);
                }
                let mut duplicates = false;
                while let Some(&next) = chars.peek().filter(|n| matches!(n, '>' | '<' | '&')) {
                    duplicates |= next == '&';
                    chars.next();
                }
                match duplicates {
                    true => while chars.next_if(|n| n.is_ascii_digit() || *n == '-').is_some() {},
                    false => {
                        while chars.next_if(|n| n.is_whitespace() && *n != '\n').is_some() {}
                        while chars
                            .next_if(|n| !n.is_whitespace() && !"|;&<>()`".contains(*n))
                            .is_some()
                        {}
                    }
                }
            }
            (None, '|' | ';' | '&' | '\n' | '(' | ')' | '`') => {
                finish(&mut words, &mut word, &mut started);
                segments.push(std::mem::take(&mut words));
                if matches!(c, '|' | '&') {
                    chars.next_if_eq(&c);
                }
            }
            (None, c) if c.is_whitespace() => finish(&mut words, &mut word, &mut started),
            (None, c) => {
                word.push(c);
                started = true;
            }
        }
    }
    finish(&mut words, &mut word, &mut started);
    segments.push(words);
    segments.retain(|words| !words.is_empty());
    segments
}

fn program(word: &str) -> &str {
    let name = word.rsplit(['/', '\\']).next().unwrap_or(word);
    name.strip_suffix(".exe").unwrap_or(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn code_searches_never_nudge() {
        for command in [
            "rg -n foo src/",
            "grep -r foo .",
            "git grep foo",
            "cd src && rg foo",
        ] {
            let call =
                json!({"cwd": env!("CARGO_MANIFEST_DIR"), "tool_input": {"command": command}});
            assert!(respond(Kind::Search, &call, true).is_none(), "{command}");
        }

        let tool = json!({"tool_name": "Grep", "tool_input": {"pattern": "fn main"}});
        assert!(respond(Kind::Search, &tool, true).is_none());
    }

    #[test]
    fn only_glab_reads_get_the_gitlab_nudge() {
        let nudged = |command: &str| {
            let call =
                json!({"cwd": env!("CARGO_MANIFEST_DIR"), "tool_input": {"command": command}});
            respond(Kind::Search, &call, true).is_some()
        };

        for command in [
            "glab mr view 42",
            "glab issue list --label bug",
            "glab ci trace 9",
            "glab api projects/1/merge_requests",
            "glab api -X GET projects/1",
            "cd repo && glab mr view 42 | head",
        ] {
            assert!(nudged(command), "{command}");
        }

        for command in [
            "glab mr create --fill",
            "glab mr note 42 -m hi",
            "glab api -X POST projects/1/issues",
            "glab api --method=PUT projects/1",
            "glab api projects/1/notes -f body=x",
            "glab api graphql -f query='mutation { x }'",
            "glab auth login",
            "glab orbit grep x",
            "git commit -m \"x; glab mr view 1\"",
        ] {
            assert!(!nudged(command), "{command}");
        }

        let call = json!({"tool_input": {"command": "glab mr view 42"}});
        assert!(respond(Kind::Search, &call, false).is_none());
    }
}
