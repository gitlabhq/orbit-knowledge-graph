use std::io::Write;

use self::error::{EXIT_GENERIC, RemoteError};

pub(crate) mod api;
pub(crate) mod client;
pub(crate) mod code;
pub(crate) mod context;
pub(crate) mod error;
pub(crate) mod graph_status;
pub(crate) mod grep;
mod legacy;
pub(crate) mod ontology;
pub(crate) mod origin;
pub(crate) mod playbook;
pub(crate) mod query;
pub(crate) mod retry;
pub(crate) mod sdlc;
pub(crate) mod server_schema;
pub(crate) mod status;
pub(crate) mod token;

pub(crate) use graph_status::run_graph_status;
pub(crate) use ontology::run_ontology;
pub(crate) use query::{QueryInput, run_query};
pub(crate) use status::run_status;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum ResponseFormat {
    Llm,
    Raw,
    #[value(help = "Graph pattern table (requires GitLab support)")]
    Gql,
}

impl ResponseFormat {
    fn as_str(self) -> &'static str {
        match self {
            ResponseFormat::Llm => "llm",
            ResponseFormat::Raw => "raw",
            ResponseFormat::Gql => "gql",
        }
    }
}

pub(crate) fn pretty_json(body: &[u8]) -> Vec<u8> {
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(value) => pretty_value(&value),
        Err(_) => body.to_vec(),
    }
}

pub(crate) fn pretty_value(value: &impl serde::Serialize) -> Vec<u8> {
    serde_json::to_vec_pretty(value).unwrap_or_default()
}

pub(crate) fn write_stdout(bytes: &[u8]) -> Result<(), RemoteError> {
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(bytes)
        .and_then(|()| stdout.write_all(b"\n"))
        .and_then(|()| stdout.flush())
        .map_err(|e| RemoteError::new(EXIT_GENERIC, format!("failed to write to stdout: {e}")))
}

pub(crate) fn write_stdout_raw(bytes: &[u8]) -> Result<(), RemoteError> {
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(bytes)
        .and_then(|()| stdout.flush())
        .map_err(|e| RemoteError::new(EXIT_GENERIC, format!("failed to write to stdout: {e}")))
}
