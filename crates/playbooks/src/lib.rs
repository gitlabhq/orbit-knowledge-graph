mod check;
mod discover;
pub mod dsl;
mod render;
mod schema;

pub use check::{CheckEnv, CheckReport, StepCheck, check_playbook};
pub use discover::{
    DiscoveredPlaybook, DiscoveryReport, PlaybookSource, REPO_PLAYBOOKS_REL, discover_playbooks,
    load_dir, load_embedded, resolve_playbook,
};
pub use dsl::{BaseType, ParsedType};
pub use render::{
    RenderedPlaybook, RenderedQuery, RenderedStep, extract_step_vars, parse_cli_inputs,
    render_playbook, render_prompt_live, render_step_live, resolve_inputs,
};
pub use schema::{
    ExtractSpec, InputSpec, OutputConfig, OutputFormat, OutputTarget, Playbook, PlaybookError,
    QueryStep, TriggerKind, TypedInput,
};
