use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use playbooks::{
    CheckEnv, CheckReport, OutputFormat, OutputTarget, Playbook, PlaybookError, RenderedQuery,
    RenderedStep, discover_playbooks, load_dir, parse_cli_inputs, render_playbook,
    resolve_playbook,
};
use serde_json::{Map, Value, json};

use super::client::OrbitClient;
use super::error::{EXIT_GENERIC, RemoteError};
use super::{ResponseFormat, pretty_value, write_stdout, write_stdout_raw};

fn err(msg: impl Into<String>) -> RemoteError {
    RemoteError::new(EXIT_GENERIC, msg.into())
}

fn map_err(e: PlaybookError) -> RemoteError {
    err(e.to_string())
}

fn user_dir() -> Option<PathBuf> {
    dirs::home_dir().map(|h| h.join(".gitlab/orbit/playbooks"))
}

fn repo_dir(repo: Option<&Path>) -> Result<PathBuf, RemoteError> {
    match repo {
        Some(p) if !p.is_dir() => Err(err(format!("--repo `{}` is not a directory", p.display()))),
        Some(p) => Ok(p.to_path_buf()),
        None => Ok(PathBuf::from(".")),
    }
}

pub(crate) fn run_list(repo: Option<&Path>, as_json: bool) -> Result<(), RemoteError> {
    let report = discover_playbooks(&repo_dir(repo)?, user_dir().as_deref()).map_err(map_err)?;
    if as_json {
        return write_stdout(&pretty_value(
            &serde_json::to_value(&report).unwrap_or(Value::Null),
        ));
    }
    for (path, msg) in &report.errors {
        eprintln!("warning: skipping {}: {msg}", path.display());
    }
    let mut out = String::new();
    for entry in &report.playbooks {
        let inputs: Vec<String> = entry
            .playbook
            .inputs
            .iter()
            .map(|(k, s)| {
                if s.required() {
                    k.clone()
                } else {
                    format!("{k}?")
                }
            })
            .collect();
        let _ = writeln!(
            out,
            "{:<22} {:<8} {:<7} ({} queries, inputs: {})\n  {}",
            entry.playbook.name,
            entry.playbook.version,
            entry.source.label(),
            entry.playbook.queries.len(),
            if inputs.is_empty() {
                "none".into()
            } else {
                inputs.join(", ")
            },
            entry.playbook.description
        );
    }
    write_stdout_raw(out.as_bytes())
}

pub(crate) fn run_show(
    target: &str,
    repo: Option<&Path>,
    as_json: bool,
) -> Result<(), RemoteError> {
    let dir = repo_dir(repo)?;
    let entry =
        resolve_playbook(target, Path::new("."), &dir, user_dir().as_deref()).map_err(map_err)?;
    if as_json {
        return write_stdout(&pretty_value(
            &serde_json::to_value(&entry).unwrap_or(Value::Null),
        ));
    }
    let yaml = orbit_utils::yaml::to_string(&entry.playbook).map_err(|e| err(e.to_string()))?;
    let header = format!("# source: {}\n", entry.source.label());
    write_stdout_raw(format!("{header}{yaml}").as_bytes())
}

pub(crate) fn run_check(
    paths: &[PathBuf],
    repo: Option<&Path>,
    as_json: bool,
) -> Result<(), RemoteError> {
    let env = CheckEnv::load_default().map_err(map_err)?;
    let mut reports: Vec<(String, CheckReport)> = Vec::new();
    let mut push = |label: String, res: Result<Playbook, String>| {
        let r = match res {
            Ok(pb) => env.check(&pb),
            Err(e) => CheckReport {
                name: label.clone(),
                version: String::new(),
                ok: false,
                steps: Vec::new(),
                errors: vec![e],
            },
        };
        reports.push((label, r));
    };

    if paths.is_empty() {
        let report =
            discover_playbooks(&repo_dir(repo)?, user_dir().as_deref()).map_err(map_err)?;
        for e in report.playbooks {
            let label = e.source.path().map_or_else(
                || format!("builtin:{}", e.playbook.name),
                |p| p.display().to_string(),
            );
            push(label, Ok(e.playbook));
        }
        for (path, msg) in report.errors {
            push(path.display().to_string(), Err(msg));
        }
    } else {
        if let Some(r) = repo {
            let _ = repo_dir(Some(r))?;
        }
        for path in paths {
            if path.is_dir() {
                let (loaded, errs) = load_dir(path);
                if loaded.is_empty() && errs.is_empty() {
                    push(
                        path.display().to_string(),
                        Err(format!("no playbooks in {}", path.display())),
                    );
                }
                loaded
                    .into_iter()
                    .for_each(|(f, pb)| push(f.display().to_string(), Ok(pb)));
                errs.into_iter()
                    .for_each(|(p, msg)| push(p.display().to_string(), Err(msg)));
            } else {
                push(
                    path.display().to_string(),
                    Playbook::from_file(path).map_err(|e| e.to_string()),
                );
            }
        }
    }

    let all_ok = reports.iter().all(|(_, r)| r.ok);
    if as_json {
        let results: Vec<Value> = reports
            .iter()
            .map(|(s, r)| json!({ "source": s, "report": r }))
            .collect();
        write_stdout(&pretty_value(
            &json!({ "ok": all_ok, "checked": reports.len(), "results": results }),
        ))?;
    } else {
        let mut out = String::new();
        for (source, r) in &reports {
            let _ = writeln!(
                out,
                "[{}] {} ({source}) — {} step(s)",
                if r.ok { "OK" } else { "FAIL" },
                r.name,
                r.steps.len()
            );
            for s in &r.steps {
                let _ = writeln!(
                    out,
                    "  - {} ({}): {}",
                    s.id,
                    s.kind,
                    if s.ok { "ok" } else { "fail" }
                );
            }
            for e in &r.errors {
                let _ = writeln!(out, "  error: {e}");
            }
        }
        write_stdout_raw(out.as_bytes())?;
    }
    if !all_ok {
        return Err(err("one or more playbooks failed validation"));
    }
    Ok(())
}

pub(crate) struct RunOptions {
    pub(crate) target: String,
    pub(crate) inputs: Vec<String>,
    pub(crate) response_format: Option<ResponseFormat>,
    pub(crate) dry_run: bool,
    pub(crate) output_file: Option<PathBuf>,
    pub(crate) repo: Option<PathBuf>,
}

pub(crate) async fn run_execute(opts: RunOptions) -> Result<(), RemoteError> {
    let dir = repo_dir(opts.repo.as_deref())?;
    let entry = resolve_playbook(&opts.target, Path::new("."), &dir, user_dir().as_deref())
        .map_err(map_err)?;
    let supplied = parse_cli_inputs(&entry.playbook, &opts.inputs).map_err(map_err)?;
    let rendered = render_playbook(&entry.playbook, &supplied, true).map_err(map_err)?;
    let format = opts
        .response_format
        .unwrap_or(match rendered.output.format {
            OutputFormat::Llm => ResponseFormat::Llm,
            OutputFormat::Raw => ResponseFormat::Raw,
            OutputFormat::Gql => ResponseFormat::Gql,
        });

    if opts.dry_run {
        let requests: Vec<Value> = rendered
            .steps
            .iter()
            .map(|s| {
                let (path, body) = step_request(s, format);
                json!({ "id": s.id, "method": "POST", "path": path, "body": body })
            })
            .collect();
        return write_stdout(&pretty_value(&json!({
            "dry_run": true,
            "playbook": rendered.name,
            "source": entry.source.label(),
            "inputs": rendered.inputs,
            "skipped_steps": rendered.skipped_steps,
            "prompt": rendered.prompt,
            "requests": requests,
        })));
    }

    let client = OrbitClient::from_env_in(&dir)?;
    let headers = [
        ("X-Orbit-Playbook", rendered.name.as_str()),
        ("X-Orbit-Playbook-Source", entry.source.label()),
    ];
    let mut results = Vec::with_capacity(rendered.steps.len());
    for step in &rendered.steps {
        let (_, body) = step_request(step, format);
        let bytes = serde_json::to_vec(&body).map_err(|e| err(e.to_string()))?;
        let raw = match &step.query {
            RenderedQuery::Named { name, .. } => client.query_named(name, bytes, &headers).await,
            RenderedQuery::Gql { .. } => client.query_raw_with_headers(bytes, &headers).await,
        }
        .map_err(|e| RemoteError::new(e.exit_code, format!("step `{}`: {e}", step.id)))?;
        let result = match format {
            ResponseFormat::Raw => serde_json::from_slice(&raw)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&raw).into_owned())),
            ResponseFormat::Llm | ResponseFormat::Gql => {
                Value::String(String::from_utf8_lossy(&raw).into_owned())
            }
        };
        results.push(json!({ "id": step.id, "description": step.description, "result": result }));
    }

    let bytes = match format {
        ResponseFormat::Raw => pretty_value(&json!({
            "playbook": rendered.name,
            "version": rendered.version,
            "source": entry.source.label(),
            "inputs": rendered.inputs,
            "prompt": rendered.prompt,
            "skipped_steps": rendered.skipped_steps,
            "steps": results,
        })),
        ResponseFormat::Llm | ResponseFormat::Gql => {
            let mut out = format!(
                "# Playbook: {} v{} [{}]\n{}\n\n",
                rendered.name,
                rendered.version,
                entry.source.label(),
                rendered.description
            );
            if let Some(p) = &rendered.prompt {
                let _ = writeln!(out, "## Prompt\n{}\n", p.trim_end());
            }
            if !rendered.skipped_steps.is_empty() {
                let _ = writeln!(
                    out,
                    "Skipped optional steps: {}\n",
                    rendered.skipped_steps.join(", ")
                );
            }
            for s in &results {
                let _ = writeln!(out, "## Step: {}", s["id"].as_str().unwrap_or("step"));
                if let Some(d) = s["description"].as_str() {
                    let _ = writeln!(out, "{d}");
                }
                let _ = writeln!(out, "{}\n", s["result"].as_str().unwrap_or("").trim_end());
            }
            out.into_bytes()
        }
    };

    if let Some(path) = opts.output_file {
        return std::fs::write(&path, &bytes)
            .map_err(|e| err(format!("write {}: {e}", path.display())));
    }
    if rendered.output.target == OutputTarget::File {
        eprintln!(
            "note: playbook declares output.target=file ({}); pass -o/--output to write a file",
            rendered.output.path.as_deref().unwrap_or("")
        );
    } else if rendered.output.target != OutputTarget::Stdout {
        eprintln!("note: non-stdout output target is handled by Duo flows; printing to stdout");
    }
    if matches!(format, ResponseFormat::Raw) {
        write_stdout(&bytes)
    } else {
        write_stdout_raw(&bytes)
    }
}

fn step_request(step: &RenderedStep, format: ResponseFormat) -> (String, Value) {
    match &step.query {
        RenderedQuery::Named { name, parameters } => {
            let mut body = Map::new();
            if !parameters.is_empty() {
                body.insert("parameters".into(), Value::Object(parameters.clone()));
            }
            body.insert(
                "response_format".into(),
                Value::String(format.as_str().into()),
            );
            (format!("/api/v4/orbit/query/{name}"), Value::Object(body))
        }
        RenderedQuery::Gql { query } => (
            "/api/v4/orbit/query".into(),
            json!({ "query": query, "response_format": format.as_str() }),
        ),
    }
}
