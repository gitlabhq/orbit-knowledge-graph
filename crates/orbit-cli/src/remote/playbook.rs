use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use playbooks::{
    CheckEnv, CheckReport, OutputFormat, OutputTarget, Playbook, PlaybookError, RenderedPlaybook,
    RenderedQuery, discover_playbooks_tolerant, load_dir_tolerant, parse_cli_inputs,
    render_playbook, resolve_playbook_with_cwd,
};
use serde_json::{Map, Value, json};

use super::client::OrbitClient;
use super::error::{EXIT_GENERIC, RemoteError};
use super::{ResponseFormat, pretty_value, write_stdout, write_stdout_raw};

fn user_playbooks_dir() -> Option<PathBuf> {
    dirs::home_dir().map(|home| home.join(".gitlab").join("orbit").join("playbooks"))
}

fn resolve_repo_dir(repo: Option<&Path>) -> Result<PathBuf, RemoteError> {
    match repo {
        Some(path) => {
            if !path.is_dir() {
                return Err(RemoteError::new(
                    EXIT_GENERIC,
                    format!(
                        "--repo path `{}` does not exist or is not a directory",
                        path.display()
                    ),
                ));
            }
            Ok(path.to_path_buf())
        }
        None => Ok(PathBuf::from(".")),
    }
}

fn map_playbook_error(err: PlaybookError) -> RemoteError {
    RemoteError::new(EXIT_GENERIC, err.to_string())
}

pub(crate) fn run_list(repo: Option<&Path>, as_json: bool) -> Result<(), RemoteError> {
    let dir = resolve_repo_dir(repo)?;
    let user_dir = user_playbooks_dir();
    let report =
        discover_playbooks_tolerant(&dir, user_dir.as_deref()).map_err(map_playbook_error)?;

    if as_json {
        let items: Vec<Value> = report
            .playbooks
            .iter()
            .map(|e| {
                let inputs: Vec<&str> = e.playbook.inputs.keys().map(String::as_str).collect();
                json!({
                    "name": e.playbook.name,
                    "version": e.playbook.version,
                    "source": e.source.label(),
                    "path": e.source.path().map(|p| p.display().to_string()),
                    "description": e.playbook.description,
                    "queries": e.playbook.queries.len(),
                    "inputs": inputs,
                    "triggers": e.playbook.triggers,
                })
            })
            .collect();
        let errors: Vec<Value> = report
            .errors
            .iter()
            .map(|e| {
                json!({
                    "path": e.path.display().to_string(),
                    "error": e.message,
                })
            })
            .collect();
        return write_stdout(&pretty_value(&json!({
            "playbooks": items,
            "errors": errors,
        })));
    }

    for err in &report.errors {
        eprintln!(
            "warning: skipping invalid playbook {}: {}",
            err.path.display(),
            err.message
        );
    }

    let mut out = String::new();
    for entry in &report.playbooks {
        let inputs: Vec<String> = entry
            .playbook
            .inputs
            .iter()
            .map(|(k, spec)| {
                if spec.required() {
                    k.clone()
                } else {
                    format!("{k}?")
                }
            })
            .collect();
        let input_str = if inputs.is_empty() {
            "none".to_string()
        } else {
            inputs.join(", ")
        };
        let _ = writeln!(
            out,
            "{:<22} {:<8} {:<7} ({} queries, inputs: {})",
            entry.playbook.name,
            entry.playbook.version,
            entry.source.label(),
            entry.playbook.queries.len(),
            input_str
        );
        let _ = writeln!(out, "  {}", entry.playbook.description);
    }
    write_stdout_raw(out.as_bytes())
}

pub(crate) fn run_show(
    target: &str,
    repo: Option<&Path>,
    as_json: bool,
) -> Result<(), RemoteError> {
    let dir = resolve_repo_dir(repo)?;
    let user_dir = user_playbooks_dir();
    let entry = resolve_playbook_with_cwd(target, Path::new("."), &dir, user_dir.as_deref())
        .map_err(map_playbook_error)?;

    if as_json {
        return write_stdout(&pretty_value(&json!({
            "source": entry.source,
            "playbook": entry.playbook,
        })));
    }

    let pb = &entry.playbook;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} v{} [{}]",
        pb.name,
        pb.version,
        entry.source.label()
    );
    if let Some(path) = entry.source.path() {
        let _ = writeln!(out, "Path: {}", path.display());
    }
    let _ = writeln!(out, "{}\n", pb.description);

    if !pb.inputs.is_empty() {
        let _ = writeln!(out, "Inputs:");
        for (name, spec) in &pb.inputs {
            let desc = spec.description.as_deref().unwrap_or("");
            let _ = writeln!(
                out,
                "  - {name}: {} (example={}): {desc}",
                spec.type_expr, spec.example
            );
        }
        let _ = writeln!(out);
    }

    let _ = writeln!(out, "Queries ({}):", pb.queries.len());
    for step in &pb.queries {
        let kind = match (&step.named, &step.gql) {
            (Some(n), _) => format!("named:{n}"),
            (_, Some(_)) => "gql".to_string(),
            _ => "unknown".to_string(),
        };
        let guard = step
            .when
            .as_ref()
            .map(|w| format!(" [when: {w}]"))
            .unwrap_or_default();
        let desc = step.description.as_deref().unwrap_or("");
        let _ = writeln!(out, "  - {} ({kind}){guard}: {desc}", step.id);
    }

    if let Some(prompt) = &pb.prompt {
        let _ = writeln!(out, "\nPrompt:\n{}", prompt.trim_end());
    }
    write_stdout_raw(out.as_bytes())
}

pub(crate) fn run_check(
    paths: &[PathBuf],
    repo: Option<&Path>,
    as_json: bool,
) -> Result<(), RemoteError> {
    let user_dir = user_playbooks_dir();

    let mut targets: Vec<(String, Result<Playbook, String>)> = Vec::new();
    if paths.is_empty() {
        let dir = resolve_repo_dir(repo)?;
        let discovered =
            discover_playbooks_tolerant(&dir, user_dir.as_deref()).map_err(map_playbook_error)?;
        for entry in discovered.playbooks {
            let label = entry
                .source
                .path()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| format!("builtin:{}", entry.playbook.name));
            targets.push((label, Ok(entry.playbook)));
        }
        for err in discovered.errors {
            targets.push((err.path.display().to_string(), Err(err.message)));
        }
    } else {
        if let Some(r) = repo {
            let _ = resolve_repo_dir(Some(r))?;
        }
        for path in paths {
            if path.is_dir() {
                let (loaded, dir_errs) = load_dir_tolerant(path);
                if loaded.is_empty() && dir_errs.is_empty() {
                    targets.push((
                        path.display().to_string(),
                        Err(format!(
                            "no playbook YAML files found in {}",
                            path.display()
                        )),
                    ));
                    continue;
                }
                for (file, pb) in loaded {
                    targets.push((file.display().to_string(), Ok(pb)));
                }
                for err in dir_errs {
                    targets.push((err.path.display().to_string(), Err(err.message)));
                }
            } else {
                targets.push((
                    path.display().to_string(),
                    Playbook::from_file(path).map_err(|e| e.to_string()),
                ));
            }
        }
    }

    let env = CheckEnv::load_default().map_err(map_playbook_error)?;
    let mut reports: Vec<(String, CheckReport)> = Vec::new();
    let mut all_ok = true;

    for (label, loaded) in targets {
        let report = match loaded {
            Ok(pb) => env.check(&pb),
            Err(err) => CheckReport {
                name: label.clone(),
                version: String::new(),
                ok: false,
                steps: Vec::new(),
                errors: vec![err],
            },
        };
        if !report.ok {
            all_ok = false;
        }
        reports.push((label, report));
    }

    if as_json {
        let payload: Vec<Value> = reports
            .iter()
            .map(|(source, report)| {
                json!({
                    "source": source,
                    "report": report,
                })
            })
            .collect();
        write_stdout(&pretty_value(&json!({
            "ok": all_ok,
            "checked": reports.len(),
            "results": payload,
        })))?;
    } else {
        let mut out = String::new();
        for (source, report) in &reports {
            let status = if report.ok { "OK" } else { "FAIL" };
            let _ = writeln!(
                out,
                "[{status}] {} ({source}) — {} step(s)",
                report.name,
                report.steps.len()
            );
            for step in &report.steps {
                let mark = if step.ok { "ok" } else { "fail" };
                let _ = writeln!(out, "  - {} ({}): {mark}", step.id, step.kind);
            }
            for err in &report.errors {
                let _ = writeln!(out, "  error: {err}");
            }
        }
        write_stdout_raw(out.as_bytes())?;
    }

    if !all_ok {
        return Err(RemoteError::new(
            EXIT_GENERIC,
            "one or more playbooks failed validation",
        ));
    }
    Ok(())
}

pub(crate) struct RunOptions {
    pub(crate) target: String,
    pub(crate) inputs: Vec<String>,
    pub(crate) input_file: Option<PathBuf>,
    pub(crate) response_format: Option<ResponseFormat>,
    pub(crate) dry_run: bool,
    pub(crate) output_file: Option<PathBuf>,
    pub(crate) repo: Option<PathBuf>,
}

pub(crate) async fn run_execute(options: RunOptions) -> Result<(), RemoteError> {
    let dir = resolve_repo_dir(options.repo.as_deref())?;
    let user_dir = user_playbooks_dir();
    let entry =
        resolve_playbook_with_cwd(&options.target, Path::new("."), &dir, user_dir.as_deref())
            .map_err(map_playbook_error)?;

    let base_inputs = match &options.input_file {
        Some(path) => Some(read_input_file(path)?),
        None => None,
    };
    let merged_inputs = parse_cli_inputs(&entry.playbook, &options.inputs, base_inputs)
        .map_err(map_playbook_error)?;
    let rendered = render_playbook(&entry.playbook, &merged_inputs).map_err(map_playbook_error)?;

    let format = resolve_format(options.response_format, rendered.output.format);

    if options.dry_run {
        let plan = build_dry_run_plan(&rendered, entry.source.label(), format);
        return write_stdout(&pretty_value(&plan));
    }

    let client = OrbitClient::from_env_in(&dir)?;
    let step_results = execute_steps(&client, &rendered, entry.source.label(), format).await?;

    let rendered_bytes = match format {
        ResponseFormat::Raw => pretty_value(&json!({
            "playbook": rendered.name,
            "version": rendered.version,
            "source": entry.source.label(),
            "inputs": rendered.inputs,
            "prompt": rendered.prompt,
            "skipped_steps": rendered.skipped_steps,
            "steps": step_results,
        })),
        ResponseFormat::Llm | ResponseFormat::Gql => {
            format_text_output(&rendered, entry.source.label(), &step_results).into_bytes()
        }
    };

    if let Some(path) = options.output_file {
        std::fs::write(&path, &rendered_bytes).map_err(|e| {
            RemoteError::new(
                EXIT_GENERIC,
                format!("failed to write playbook output to {}: {e}", path.display()),
            )
        })?;
        return Ok(());
    }

    match rendered.output.target {
        OutputTarget::Stdout => {}
        OutputTarget::File => {
            eprintln!(
                "note: playbook declares output.target=file ({}); printing to stdout (pass -o/--output to write a file)",
                rendered.output.path.as_deref().unwrap_or("")
            );
        }
        OutputTarget::MrNote => {
            eprintln!(
                "note: output.target=mr_note is handled by Duo flows/triggers; printing to stdout"
            );
        }
        OutputTarget::Issue => {
            eprintln!(
                "note: output.target=issue is handled by Duo flows/triggers; printing to stdout"
            );
        }
    }

    if matches!(format, ResponseFormat::Raw) {
        write_stdout(&rendered_bytes)
    } else {
        write_stdout_raw(&rendered_bytes)
    }
}

async fn execute_steps(
    client: &OrbitClient,
    rendered: &RenderedPlaybook,
    source_label: &str,
    format: ResponseFormat,
) -> Result<Vec<Value>, RemoteError> {
    let headers = [
        ("X-Orbit-Playbook", rendered.name.as_str()),
        ("X-Orbit-Playbook-Source", source_label),
    ];
    let mut results = Vec::with_capacity(rendered.steps.len());

    for step in &rendered.steps {
        let raw_bytes = match &step.query {
            RenderedQuery::Named { name, parameters } => {
                let mut body = Map::new();
                if !parameters.is_empty() {
                    body.insert("parameters".into(), Value::Object(parameters.clone()));
                }
                body.insert(
                    "response_format".into(),
                    Value::String(format.as_str().into()),
                );
                let bytes = serde_json::to_vec(&Value::Object(body)).map_err(|e| {
                    RemoteError::new(EXIT_GENERIC, format!("failed to serialize request: {e}"))
                })?;
                client.query_named(name, bytes, &headers).await
            }
            RenderedQuery::Gql { query } => {
                let bytes = serde_json::to_vec(&json!({
                    "query": query,
                    "response_format": format.as_str(),
                }))
                .map_err(|e| {
                    RemoteError::new(EXIT_GENERIC, format!("failed to serialize request: {e}"))
                })?;
                client.query_raw_with_headers(bytes, &headers).await
            }
        }
        .map_err(|err| RemoteError::new(err.exit_code, format!("step `{}`: {err}", step.id)))?;

        let parsed_result = match format {
            ResponseFormat::Raw => serde_json::from_slice(&raw_bytes).unwrap_or_else(|_| {
                Value::String(String::from_utf8_lossy(&raw_bytes).into_owned())
            }),
            ResponseFormat::Llm | ResponseFormat::Gql => {
                Value::String(String::from_utf8_lossy(&raw_bytes).into_owned())
            }
        };

        results.push(json!({
            "id": step.id,
            "description": step.description,
            "query": step.query,
            "result": parsed_result,
        }));
    }

    Ok(results)
}

fn format_text_output(
    rendered: &RenderedPlaybook,
    source_label: &str,
    step_results: &[Value],
) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "# Playbook: {} v{} [{}]",
        rendered.name, rendered.version, source_label
    );
    let _ = writeln!(out, "{}\n", rendered.description);

    if let Some(prompt) = &rendered.prompt {
        let _ = writeln!(out, "## Prompt\n{}\n", prompt.trim_end());
    }

    if !rendered.skipped_steps.is_empty() {
        let _ = writeln!(
            out,
            "Skipped optional steps: {}\n",
            rendered.skipped_steps.join(", ")
        );
    }

    for step in step_results {
        let id = step["id"].as_str().unwrap_or("step");
        let _ = writeln!(out, "## Step: {id}");
        if let Some(desc) = step["description"].as_str() {
            let _ = writeln!(out, "{desc}");
        }
        let body = step["result"].as_str().unwrap_or("");
        let _ = writeln!(out, "{}\n", body.trim_end());
    }

    out
}

fn build_dry_run_plan(
    rendered: &RenderedPlaybook,
    source_label: &str,
    format: ResponseFormat,
) -> Value {
    let requests: Vec<Value> = rendered
        .steps
        .iter()
        .map(|step| match &step.query {
            RenderedQuery::Named { name, parameters } => {
                let mut body = Map::new();
                if !parameters.is_empty() {
                    body.insert("parameters".into(), Value::Object(parameters.clone()));
                }
                body.insert(
                    "response_format".into(),
                    Value::String(format.as_str().into()),
                );
                json!({
                    "id": step.id,
                    "description": step.description,
                    "method": "POST",
                    "path": format!("/api/v4/orbit/query/{name}"),
                    "body": Value::Object(body),
                })
            }
            RenderedQuery::Gql { query } => json!({
                "id": step.id,
                "description": step.description,
                "method": "POST",
                "path": "/api/v4/orbit/query",
                "body": {
                    "query": query,
                    "response_format": format.as_str(),
                },
            }),
        })
        .collect();

    json!({
        "dry_run": true,
        "playbook": rendered.name,
        "version": rendered.version,
        "source": source_label,
        "inputs": rendered.inputs,
        "skipped_steps": rendered.skipped_steps,
        "prompt": rendered.prompt,
        "requests": requests,
    })
}

fn resolve_format(
    override_fmt: Option<ResponseFormat>,
    default_fmt: OutputFormat,
) -> ResponseFormat {
    match override_fmt {
        Some(fmt) => fmt,
        None => match default_fmt {
            OutputFormat::Llm => ResponseFormat::Llm,
            OutputFormat::Raw => ResponseFormat::Raw,
            OutputFormat::Gql => ResponseFormat::Gql,
        },
    }
}

fn read_input_file(path: &Path) -> Result<Map<String, Value>, RemoteError> {
    let text = std::fs::read_to_string(path).map_err(|e| {
        RemoteError::new(
            EXIT_GENERIC,
            format!("failed to read input file {}: {e}", path.display()),
        )
    })?;
    let value: Value = orbit_utils::yaml::from_str(&text).map_err(|e| {
        RemoteError::new(
            EXIT_GENERIC,
            format!("failed to parse input file {}: {e}", path.display()),
        )
    })?;
    value.as_object().cloned().ok_or_else(|| {
        RemoteError::new(
            EXIT_GENERIC,
            format!(
                "input file {} must contain a YAML/JSON object",
                path.display()
            ),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    #[tokio::test]
    async fn execute_steps_hits_named_and_gql_endpoints_with_playbook_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = std::thread::spawn(move || {
            let mut seen = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                seen.push(req);
                let body = "query_type: traversal\nnodes:\n  User[1]{id}: 1\n";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).unwrap();
            }
            seen
        });

        let embedded = playbooks::load_embedded().unwrap();
        let mr_brief = embedded.iter().find(|p| p.name == "mr-brief").unwrap();
        let inputs = parse_cli_inputs(mr_brief, &["username=gitlab-bot".into()], None).unwrap();
        let rendered = render_playbook(mr_brief, &inputs).unwrap();
        assert_eq!(rendered.steps.len(), 2);

        let client = OrbitClient::for_test(&format!("http://{addr}"), "test-token").unwrap();
        let results = execute_steps(&client, &rendered, "gitlab", ResponseFormat::Llm)
            .await
            .unwrap();
        assert_eq!(results.len(), 2);

        let requests = server.join().unwrap();
        assert!(requests[0].starts_with("POST /api/v4/orbit/query/my_mrs_with_pipelines "));
        assert!(
            requests[0]
                .to_ascii_lowercase()
                .contains("x-orbit-playbook: mr-brief")
        );
        assert!(
            requests[0]
                .to_ascii_lowercase()
                .contains("x-orbit-playbook-source: gitlab")
        );
        assert!(requests[1].starts_with("POST /api/v4/orbit/query "));
        assert!(requests[1].contains("REVIEWER"));
    }
}
