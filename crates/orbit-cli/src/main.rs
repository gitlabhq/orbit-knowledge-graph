#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod commands;
mod database;
mod descriptions;
mod list;
mod remote;
mod settings;
mod skill;
mod sql;
mod sql_format;
mod telemetry;
mod tui;
mod version;
mod workspace;

use anyhow::{Context, Result};
use clap::builder::TypedValueParser;
use clap::{Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use orbit_log_fields::debug;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// Only bounds commands too fast to hide a round trip behind their own work.
/// Raising it buys no extra delivery and lengthens exit against a dead collector.
const TELEMETRY_FLUSH_TIMEOUT: Duration = Duration::from_millis(500);
/// A detached `send-event` child has no caller waiting, so it can give the collector longer.
const DETACHED_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Parser)]
#[command(name = "orbit", version = version::get())]
#[command(
    about = descriptions::short("cli"),
    after_help = descriptions::summary("cli")
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Args, Debug, PartialEq)]
struct IndexArgs {
    /// Repository path, a folder inside one, or a directory that holds repositories (default: current directory).
    #[arg(value_name = "PATH", default_value = ".")]
    path: PathBuf,

    /// Include detailed statistics, with the slowest files per phase
    #[arg(short, long)]
    stats: bool,

    /// Verbose logging to stderr
    #[arg(short, long)]
    verbose: bool,

    /// DuckDB file to write (default: ~/.gitlab/orbit/graph.duckdb).
    #[arg(long, value_name = "PATH")]
    db: Option<PathBuf>,

    /// Seconds a language family may take before the run stops (default: no limit).
    #[arg(long, value_name = "SECONDS")]
    budget: Option<u64>,

    /// Start the index in the background and return once it holds its locks.
    #[arg(long = "async", conflicts_with_all = ["wait", "timeout", "stats", "verbose"])]
    detach: bool,

    /// Index in the foreground, first waiting for a running index of the same repository
    /// (the default).
    // Not read: blocking is already the default.
    #[arg(long)]
    wait: bool,

    /// Seconds to wait for a running index or open readers before exiting with code 75
    /// (default: ORBIT_WAIT_TIMEOUT_MS, else 600).
    #[arg(long, value_name = "SECONDS")]
    timeout: Option<u64>,

    #[arg(long, value_name = "PATH", hide = true, conflicts_with = "detach")]
    ready_file: Option<PathBuf>,
}

impl IndexArgs {
    fn into_parts(self) -> (PathBuf, commands::index::incremental::Options, bool) {
        let options = commands::index::incremental::Options {
            stats: self.stats,
            verbose: self.verbose,
            db: self.db,
            budget_seconds: self.budget,
            wait: self.timeout.map(Duration::from_secs),
            ready_file: self.ready_file,
            ..Default::default()
        };
        (self.path, options, self.detach)
    }
}

#[derive(Args, Debug, PartialEq)]
#[command(about = descriptions::short("grep"), long_about = descriptions::long("grep"))]
struct GrepArgs {
    #[arg(
        value_name = "QUERY",
        required_unless_present = "regexp",
        help = "One query. Quote 'a|b|c' for OR alternatives."
    )]
    query: Option<String>,

    /// A pattern to search for, as with `rg -e`; repeatable. QUERY is then read as a path.
    #[arg(short = 'e', long, value_name = "PATTERN")]
    regexp: Vec<String>,

    /// Match each pattern as a literal string, not a regex.
    #[arg(short = 'F', long)]
    fixed_strings: bool,

    /// Only match whole words.
    #[arg(short = 'w', long)]
    word_regexp: bool,

    /// Print the lines that do not match.
    #[arg(short = 'v', long)]
    invert_match: bool,

    /// Print NUM lines after each match.
    #[arg(short = 'A', long, value_name = "NUM")]
    after_context: Option<usize>,

    /// Print NUM lines before each match.
    #[arg(short = 'B', long, value_name = "NUM")]
    before_context: Option<usize>,

    /// Print NUM lines before and after each match; `-NUM` works too.
    #[arg(short = 'C', long = "context", value_name = "NUM")]
    context_lines: Option<usize>,

    /// Stop after NUM matching lines in each file.
    #[arg(short = 'm', long, value_name = "NUM")]
    max_count: Option<u64>,

    /// Print only the paths of files with matches.
    #[arg(short = 'l', long)]
    files_with_matches: bool,

    /// Print each matching file with its number of matching lines.
    #[arg(short = 'c', long)]
    count: bool,

    /// Print nothing; exit 0 when something matches and 1 otherwise.
    #[arg(short = 'q', long)]
    quiet: bool,

    /// Search only files matching GLOB, or skip them with a leading `!`, as with `rg -g`;
    /// repeatable.
    #[arg(short = 'g', long, value_name = "GLOB")]
    glob: Vec<String>,

    /// Search only files whose name matches GLOB, as with `grep --include`; repeatable.
    #[arg(long, value_name = "GLOB")]
    include: Vec<String>,

    /// Skip files whose name matches GLOB, as with `grep --exclude`; repeatable.
    #[arg(long, value_name = "GLOB")]
    exclude: Vec<String>,

    /// Skip directories named DIR, as with `grep --exclude-dir`; repeatable.
    #[arg(long, value_name = "DIR")]
    exclude_dir: Vec<String>,

    /// Search only files of TYPE, such as `rust` or `py`, as with `rg -t`; repeatable.
    #[arg(short = 't', long = "type", value_name = "TYPE")]
    file_type: Vec<String>,

    /// Skip files of TYPE, as with `rg -T`; repeatable.
    #[arg(short = 'T', long, value_name = "TYPE")]
    type_not: Vec<String>,

    /// Repository path (default: current directory).
    #[arg(long, value_name = "PATH")]
    repo: Option<PathBuf>,

    /// Print `[Omitted long line]` in place of lines longer than NUM bytes, as with `rg -M`
    /// (default: print every line in full).
    #[arg(short = 'M', long, value_name = "NUM")]
    max_columns: Option<usize>,

    #[arg(
        value_name = "PATH",
        help = "Files or directories to search, as in `rg PATTERN [PATH...]`: relative to the \
                current directory or the repository, and globs such as `crates/*/src/lib.rs` \
                work. A GitLab `group/project`, `Project[id]`, or `Group[id]` searches that \
                project or group in GitLab."
    )]
    paths: Vec<String>,

    /// Read a specific revision DuckDB file.
    #[arg(long, value_name = "PATH")]
    db: Option<PathBuf>,
}

async fn run_grep(args: GrepArgs) -> Result<()> {
    use commands::grep::{Options, Output};
    let mut paths = Vec::new();
    let query = match args.regexp.is_empty() {
        true => args.query,
        false => {
            paths.extend(args.query);
            Some(args.regexp.join("|"))
        }
    };
    paths.extend(args.paths);
    let globs = args
        .glob
        .into_iter()
        .chain(args.include)
        .chain(args.exclude.into_iter().map(|glob| format!("!{glob}")))
        .chain(
            args.exclude_dir
                .into_iter()
                .map(|dir| format!("!{}/", dir.trim_end_matches('/'))),
        )
        .collect();
    let around = args.context_lines.unwrap_or(0);
    let options = Options {
        fixed: args.fixed_strings,
        word: args.word_regexp,
        invert: args.invert_match,
        before: args.before_context.unwrap_or(around),
        after: args.after_context.unwrap_or(around),
        max_count: args.max_count,
        globs,
        types: args.file_type,
        types_not: args.type_not,
        max_columns: args.max_columns,
        output: match (args.quiet, args.files_with_matches, args.count) {
            (true, _, _) => Output::Quiet,
            (_, true, _) => Output::Files,
            (_, _, true) => Output::Count,
            _ => Output::Lines,
        },
    };
    commands::grep::run(query, args.repo, args.db, paths, options).await
}

/// grep and rg flags that `orbit grep` already behaves as: line numbers, recursion, ignoring
/// case, skipping binaries, regex syntax, file names, and quiet errors.
const GREP_NOOP_SHORTS: &str = "nrRiIEPHhsS";
const GREP_NOOP_LONGS: &[&str] = &[
    "binary-files",
    "color",
    "colour",
    "dereference-recursive",
    "extended-regexp",
    "heading",
    "ignore-case",
    "line-number",
    "no-filename",
    "no-heading",
    "no-messages",
    "perl-regexp",
    "recursive",
    "smart-case",
    "with-filename",
];

const GLAB_UPDATE_COMMAND: &str = "update";

/// glab owns `update` but forwards `--help` here, so list it under glab.
fn cli_command(launcher: &str) -> clap::Command {
    let command = Cli::command();
    if launcher != commands::setup::spec::GLAB_LAUNCHER {
        return command;
    }
    command.bin_name(launcher).subcommand(
        clap::Command::new(GLAB_UPDATE_COMMAND)
            .about("Update the Orbit binary to the latest version"),
    )
}

/// Lets `orbit grep` take rg and grep invocations as agents write them, so a stray flag costs no
/// turn: flags it already behaves as are dropped, unsupported ones are dropped with a warning,
/// and `-NUM` means `-C NUM`.
fn tolerate_grep_flags(args: Vec<std::ffi::OsString>) -> Vec<std::ffi::OsString> {
    if args.get(1).and_then(|arg| arg.to_str()) != Some("grep") {
        return args;
    }
    let command = Cli::command();
    let Some(grep) = command.find_subcommand("grep") else {
        return args;
    };
    let short = |c: char| grep.get_arguments().find(|arg| arg.get_short() == Some(c));
    let long = |name: &str| {
        grep.get_arguments()
            .find(|arg| arg.get_long() == Some(name))
    };
    let takes_value = |arg: &clap::Arg| arg.get_action().takes_values();
    let mut out = args[..2].to_vec();
    let mut rest = args.into_iter().skip(2);
    while let Some(arg) = rest.next() {
        let Some(text) = arg.to_str().map(str::to_string) else {
            out.push(arg);
            continue;
        };
        if text == "--" {
            out.push(arg);
            out.extend(rest);
            break;
        }
        if let Some(body) = text.strip_prefix("--") {
            let name = body.split('=').next().unwrap_or(body);
            match long(name) {
                Some(found) => {
                    let value_next = takes_value(found) && !body.contains('=');
                    out.push(arg);
                    if value_next {
                        out.extend(rest.next());
                    }
                }
                None if name == "help" => out.push(arg),
                None if GREP_NOOP_LONGS.contains(&name) => {}
                None => eprintln!("orbit grep: ignoring unsupported flag --{name}"),
            }
            continue;
        }
        let Some(cluster) = text.strip_prefix('-').filter(|c| !c.is_empty()) else {
            out.push(arg);
            continue;
        };
        if cluster.chars().all(|c| c.is_ascii_digit()) {
            out.extend(["-C".into(), cluster.into()]);
            continue;
        }
        let first = cluster.chars().next().expect("cluster is not empty");
        let flag_like = cluster.chars().all(|c| c.is_ascii_alphanumeric())
            || short(first).is_some_and(takes_value);
        if !flag_like {
            out.push(format!("--regexp={text}").into());
            continue;
        }
        let (mut kept, mut value_next) = (String::new(), false);
        for (at, c) in cluster.char_indices() {
            match short(c) {
                Some(found) if takes_value(found) => {
                    let value = &cluster[at + c.len_utf8()..];
                    kept.push(c);
                    kept.push_str(value);
                    value_next = value.is_empty();
                    break;
                }
                Some(_) => kept.push(c),
                None if GREP_NOOP_SHORTS.contains(c) => {}
                None => eprintln!("orbit grep: ignoring unsupported flag -{c}"),
            }
        }
        if !kept.is_empty() {
            out.push(format!("-{kept}").into());
        }
        if value_next {
            out.extend(rest.next());
        }
    }
    out
}

fn context_target_help() -> String {
    format!(
        "File:<id>, Definition:<id> from `{} grep`, file paths, path:start-end line ranges, directories, names, or GitLab targets: mr:42, issue:7, branch:name, pipeline:123, job:456, commit:sha, GitLab URLs, with repo:group/project for another project. Mix or repeat targets; quote paths with spaces. No targets reads the current branch.",
        commands::setup::spec::launcher()
    )
}

fn sql_long_about() -> String {
    format!(
        "Run a read-only SQL query against the local DuckDB graph.\n\n\
         Queries include all indexed revisions by default. Use --repo to select \
         a checkout or --db to select a database. `{} workspace schema` lists the tables.",
        commands::setup::spec::launcher()
    )
}

#[derive(Args, Debug, PartialEq)]
#[command(about = descriptions::short("context"), long_about = descriptions::long("context"))]
struct ContextArgs {
    #[arg(value_name = "TARGET", help = context_target_help())]
    target: Vec<String>,

    /// Repository path (default: current directory).
    #[arg(long, value_name = "PATH")]
    repo: Option<PathBuf>,

    /// Read a specific revision DuckDB file.
    #[arg(long, value_name = "PATH")]
    db: Option<PathBuf>,
}

#[derive(Args, Debug, PartialEq)]
#[command(about = descriptions::short("run_sql"))]
#[command(long_about = sql_long_about())]
struct SqlArgs {
    /// SQL query, or `-` to read from stdin.
    #[arg(value_name = "QUERY", conflicts_with = "file")]
    query: Option<String>,

    /// Read SQL from a file.
    #[arg(long, short, value_name = "PATH")]
    file: Option<PathBuf>,

    /// Output format.
    #[arg(long, short = 'F', default_value = "table")]
    format: sql_format::Format,

    /// Query only this checkout's current revision.
    #[arg(long, value_name = "PATH", conflicts_with = "all")]
    repo: Option<PathBuf>,

    /// Query every indexed repository and commit (the default).
    #[arg(long)]
    all: bool,

    /// Read a specific revision DuckDB file.
    #[arg(long, value_name = "PATH")]
    db: Option<PathBuf>,
}

#[derive(Args, Debug, PartialEq)]
#[command(about = descriptions::short("get_graph_schema"))]
struct SchemaArgs {
    /// Read a specific revision DuckDB file.
    #[arg(long, value_name = "PATH")]
    db: Option<PathBuf>,

    /// Emit JSON instead of the default table view.
    #[arg(long)]
    raw: bool,

    /// Optional table names to scope the output.
    /// When provided, only columns for those tables are shown.
    /// e.g. `orbit workspace schema gl_definition gl_edge`
    #[arg(value_name = "TABLE")]
    tables: Vec<String>,
}

/// List the repositories indexed in the local DuckDB graph.
#[derive(Args, Debug, PartialEq)]
struct ListArgs {
    /// Output format.
    #[arg(long, short = 'F', default_value = "table")]
    format: sql_format::Format,

    /// Read a specific manifest DuckDB file.
    #[arg(long, value_name = "PATH")]
    db: Option<PathBuf>,
}

#[derive(Args, Debug, PartialEq)]
#[command(about = descriptions::short("workspace"), long_about = descriptions::long("workspace"))]
struct WorkspaceArgs {
    #[command(subcommand)]
    command: WorkspaceCommands,
}

#[derive(Subcommand, Debug, PartialEq)]
enum WorkspaceCommands {
    #[command(about = descriptions::short("index"))]
    Index(IndexArgs),
    Sql(SqlArgs),
    Schema(SchemaArgs),
    List(ListArgs),
    Reset(ResetArgs),
}

/// Delete the local graph so the next index starts from nothing. Settings stay.
#[derive(Args, Debug, PartialEq)]
struct ResetArgs {
    /// Skip the confirmation prompt.
    #[arg(long, short = 'y')]
    yes: bool,

    /// Print what would be removed and exit without removing it.
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args, Debug, PartialEq)]
#[command(group(clap::ArgGroup::new("graph_status_scope").args(["full_path", "namespace_id", "project_id"])))]
struct GraphStatusArgs {
    /// Full path of a project or group, such as `gitlab-org/gitlab`.
    #[arg(long)]
    full_path: Option<String>,

    /// Namespace (group) ID to inspect.
    #[arg(long)]
    namespace_id: Option<i64>,

    /// Project ID to inspect.
    #[arg(long)]
    project_id: Option<i64>,

    #[arg(
        long,
        help = "Output format. Default: a summary in a terminal, raw JSON otherwise.",
        value_parser = clap::builder::PossibleValuesParser::new(["llm", "raw"])
            .map(|value| match value.as_str() {
                "raw" => remote::ResponseFormat::Raw,
                _ => remote::ResponseFormat::Llm,
            })
    )]
    response_format: Option<remote::ResponseFormat>,
}

impl GraphStatusArgs {
    fn has_scope(&self) -> bool {
        self.full_path.is_some() || self.namespace_id.is_some() || self.project_id.is_some()
    }

    async fn run(self) -> Result<(), remote::error::RemoteError> {
        remote::run_graph_status(
            self.full_path,
            self.namespace_id,
            self.project_id,
            self.response_format,
        )
        .await
    }
}

#[derive(Args, Debug, PartialEq)]
#[command(about = descriptions::short("skills"), long_about = descriptions::long("skills"))]
struct SkillsArgs {
    #[command(subcommand)]
    command: Option<SkillsCommands>,

    /// Skill name or a path in the default orbit skill.
    #[arg(value_name = "NAME_OR_PATH", hide = true)]
    name_or_path: Option<String>,

    /// File to print from the named skill.
    #[arg(value_name = "PATH", hide = true)]
    path: Option<String>,
}

#[derive(Subcommand, Debug, PartialEq)]
enum SkillsCommands {
    #[command(
        about = "Print an instance-matched agent skill file.",
        long_about = "Print a file from an agent skill served by the selected instance. The orbit skill is composed with local CLI guidance; other skills are printed as the server returns them."
    )]
    Get {
        /// Skill name.
        #[arg(value_name = "NAME")]
        name: String,

        /// File relative to the skill root.
        #[arg(value_name = "PATH", default_value = "SKILL.md")]
        path: String,
    },
}

#[derive(Args, Debug, PartialEq)]
struct SetupFlags {
    /// Skip the prompts: use the pre-selected agents and the default components, minus
    /// `--skip`, plus `--install`.
    #[arg(long, short = 'y')]
    yes: bool,

    /// Print what would change and exit without writing.
    #[arg(long)]
    dry_run: bool,

    /// List every file touched instead of a per-component summary.
    #[arg(long, short = 'v')]
    verbose: bool,

    /// Write into the current project instead of the user-global config
    /// files.
    #[arg(long)]
    project: bool,

    /// Project directory (implies --project; default: current directory).
    #[arg(long, value_name = "PATH")]
    dir: Option<PathBuf>,
}

impl SetupFlags {
    fn to_options(
        &self,
        agents: Vec<String>,
        all: bool,
        index: bool,
        components: std::collections::BTreeSet<commands::setup::Component>,
        ask_agent_plugins: bool,
        skill: commands::setup::SkillRequest,
    ) -> commands::setup::Options {
        commands::setup::Options {
            agents,
            all,
            yes: self.yes,
            dry_run: self.dry_run,
            verbose: self.verbose,
            index,
            components,
            ask_agent_plugins,
            skill,
        }
    }

    fn target(
        &self,
        machine: &commands::setup::detect::Machine,
    ) -> Result<commands::setup::Target> {
        if self.project || self.dir.is_some() {
            commands::setup::Target::project(self.dir.clone())
        } else {
            Ok(commands::setup::Target::Global(machine.clone()))
        }
    }
}

#[derive(Subcommand)]
enum Commands {
    /// Print the version string and exit.
    Version,
    Grep(Box<GrepArgs>),
    Context(ContextArgs),
    Workspace(WorkspaceArgs),
    #[command(hide = true)]
    Index(IndexArgs),
    #[command(hide = true)]
    Sql(SqlArgs),
    #[command(hide = true)]
    List(ListArgs),
    #[command(name = "skills", alias = "skill")]
    Skills(SkillsArgs),
    #[command(about = descriptions::short("setup"), long_about = descriptions::long("setup"))]
    Setup {
        /// Agents to pre-select in the picker. Default: every agent detected
        /// on this machine.
        #[arg(value_name = "AGENT", value_parser = commands::setup::agent_name_parser())]
        agents: Vec<String>,

        /// Configure every supported agent, detected or not.
        #[arg(long, conflicts_with = "agents")]
        all: bool,

        /// Add a component without asking, such as `agent-plugins` (repeatable).
        #[arg(long, value_enum, value_name = "COMPONENT")]
        install: Vec<commands::setup::Component>,

        /// Leave a component out (repeatable). By default setup installs hooks, through which
        /// each agent loads the Orbit instructions, skill, and agent-plugins, which show Orbit
        /// calls in Claude Code, OpenCode, and Pi. `instructions` removes the
        /// instruction block an earlier release wrote to CLAUDE.md or AGENTS.md.
        #[arg(long, value_enum, value_name = "COMPONENT")]
        skip: Vec<commands::setup::Component>,

        /// Do not index the current repository after configuring.
        #[arg(long)]
        no_index: bool,

        /// Keep GitLab Duo and Claude Code on local Orbit: setup does not
        /// contact GitLab, and their hooks print local-only instructions even
        /// when signed in.
        #[arg(long, env = "ORBIT_NO_GITLAB", value_parser = clap::builder::FalseyValueParser::new())]
        no_gitlab: bool,

        /// What to install as the `orbit` skill. `wrapper` loads the real
        /// skill when the agent reads it. `full` writes the skill tree now,
        /// for agents that cannot run commands at that point; it needs the
        /// instance for the current content and falls back to the embedded
        /// skill when the instance does not answer. Without this flag, an
        /// agent that cannot run commands (Duo) gets `full`, and a directory
        /// keeps the kind it already has.
        #[arg(long, value_enum)]
        skill: Option<commands::setup::SkillKind>,

        #[command(flatten)]
        flags: SetupFlags,
    },
    #[command(about = descriptions::short("uninstall"), long_about = descriptions::long("uninstall"))]
    Uninstall {
        /// Agents to clean up. Default: all of them.
        #[arg(value_name = "AGENT", value_parser = commands::setup::agent_name_parser())]
        agents: Vec<String>,

        #[command(flatten)]
        flags: SetupFlags,
    },
    #[command(hide = true)]
    HookGuard {
        #[arg(value_name = "KIND")]
        kind: commands::hook_guard::Kind,

        #[arg(long, hide = true)]
        graph_first: bool,

        #[arg(long, hide = true, value_name = "MODE")]
        mode: Option<String>,

        /// Also point glab calls at Orbit's GitLab search and context; setup adds it when Orbit reaches GitLab.
        #[arg(long, hide = true)]
        gitlab: bool,

        #[arg(long, hide = true, conflicts_with = "gitlab")]
        no_gitlab: bool,
    },
    /// Sends one command event; every command runs it detached so none waits on telemetry.
    #[command(hide = true)]
    SendEvent {
        #[arg(value_name = "COMMAND")]
        command: String,

        #[arg(long, value_name = "MS")]
        duration_ms: u64,

        #[arg(long, value_name = "CODE", default_value_t = 0)]
        exit_code: i32,
    },
    /// Refreshes edited files into the incremental graph; `grep` and `context` run it detached.
    #[command(hide = true)]
    Refresh {
        repo: PathBuf,
        #[arg(long, value_name = "PATH")]
        db: Option<PathBuf>,
        #[arg(last = true)]
        files: Vec<String>,
    },
    /// POST a query to the remote Orbit API and stream the response.
    #[command(group(clap::ArgGroup::new("input").required(true).args(["query", "file"])))]
    Query {
        #[arg(value_name = "QUERY", help = "Query text")]
        query: Option<String>,

        #[arg(
            long,
            value_name = "FILE",
            help = "Read a request envelope from FILE, or from stdin when FILE is '-'"
        )]
        file: Option<String>,

        /// Server response format. Overrides the body's `response_format`;
        /// defaults to `llm` when neither is set.
        #[arg(long, value_enum)]
        response_format: Option<remote::ResponseFormat>,
    },
    /// Show Orbit cluster health, or indexing progress for a namespace or project.
    ///
    /// Without a scope flag, shows cluster health. With `--full-path`, `--namespace-id`, or
    /// `--project-id`, shows indexing progress for that scope.
    Status(GraphStatusArgs),
    /// Show the remote Orbit schema: node types, properties, and edges.
    #[command(alias = "ontology")]
    Schema {
        /// Node names to expand with their properties. Quote '*' to expand all.
        #[arg(value_name = "NODE")]
        nodes: Vec<String>,

        #[arg(long, value_name = "PATH", hide = true)]
        db: Option<PathBuf>,

        #[arg(long, hide = true)]
        raw: bool,
    },
    /// Show indexing progress for a namespace or project.
    ///
    /// Without a scope flag, inspects the project behind this clone's `origin` remote.
    #[command(name = "graph-status", hide = true)]
    GraphStatus(GraphStatusArgs),
    /// Read and write persisted CLI settings (`~/.gitlab/orbit/settings.json`).
    Config {
        #[command(subcommand)]
        command: ConfigCommands,
    },
    #[command(about = "Run, inspect, list, and validate Orbit playbooks.")]
    Playbook(PlaybookArgs),
}

#[derive(Args, Debug, PartialEq)]
struct PlaybookArgs {
    #[command(subcommand)]
    command: PlaybookCommands,
}

#[derive(Subcommand, Debug, PartialEq)]
enum PlaybookCommands {
    #[command(about = "List available playbooks from this repo, user directory, and built-ins.")]
    List {
        #[arg(
            long,
            value_name = "PATH",
            help = "Repository directory to scan for .orbit/playbooks/"
        )]
        repo: Option<PathBuf>,
        #[arg(long, help = "Print results as JSON")]
        json: bool,
    },
    #[command(about = "Show inputs, queries, and prompt for a playbook.")]
    Show {
        #[arg(value_name = "PLAYBOOK", help = "Playbook name or path to a YAML file")]
        target: String,
        #[arg(
            long,
            value_name = "PATH",
            help = "Repository directory to scan for .orbit/playbooks/"
        )]
        repo: Option<PathBuf>,
        #[arg(long, help = "Print details as JSON")]
        json: bool,
    },
    #[command(
        about = "Validate playbook files offline against named queries and the Orbit ontology."
    )]
    Check {
        #[arg(
            value_name = "PATH",
            help = "Playbook YAML file(s) or directory to check (default: all discovered)"
        )]
        paths: Vec<PathBuf>,
        #[arg(
            long,
            value_name = "PATH",
            help = "Repository directory to scan for .orbit/playbooks/"
        )]
        repo: Option<PathBuf>,
        #[arg(long, help = "Print check report as JSON")]
        json: bool,
    },
    #[command(about = "Run a playbook by name or file path against Orbit.")]
    Run {
        #[arg(value_name = "PLAYBOOK", help = "Playbook name or path to a YAML file")]
        target: String,
        #[arg(
            short = 'i',
            long = "input",
            value_name = "KEY=VALUE",
            help = "Playbook input value (repeatable)"
        )]
        inputs: Vec<String>,
        #[arg(
            long,
            value_name = "FILE",
            help = "Load inputs from a YAML or JSON object file"
        )]
        input_file: Option<PathBuf>,
        #[arg(long, value_enum, help = "Override response format (llm, raw, gql)")]
        response_format: Option<remote::ResponseFormat>,
        #[arg(
            long,
            help = "Print rendered requests and prompt without calling Orbit"
        )]
        dry_run: bool,
        #[arg(
            short = 'o',
            long = "output",
            value_name = "FILE",
            help = "Write rendered playbook output to FILE"
        )]
        output: Option<PathBuf>,
        #[arg(
            long,
            value_name = "PATH",
            help = "Repository directory to scan for .orbit/playbooks/"
        )]
        repo: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum ConfigCommands {
    /// Print the saved value of a setting.
    Get {
        #[arg(value_name = "KEY")]
        key: String,
    },
    /// Save a setting, such as `telemetry.enabled false`.
    Set {
        #[arg(value_name = "KEY")]
        key: String,
        #[arg(value_name = "VALUE")]
        value: String,
    },
    /// List all known settings and their saved values.
    List,
}

#[tokio::main]
async fn main() -> Result<()> {
    let matches = match cli_command(commands::setup::spec::launcher())
        .try_get_matches_from(tolerate_grep_flags(std::env::args_os().collect()))
    {
        Ok(matches) => matches,
        Err(_) if std::env::args().any(|arg| arg == "hook-guard") => return Ok(()),
        Err(error) => error.exit(),
    };
    if matches.subcommand_name() == Some(GLAB_UPDATE_COMMAND) {
        anyhow::bail!("run `glab orbit update` to update Orbit");
    }
    let cli = Cli::from_arg_matches(&matches).expect("clap already validated the arguments");
    match &cli.command {
        Commands::HookGuard {
            kind,
            gitlab,
            no_gitlab,
            ..
        } => {
            let started = Instant::now();
            if commands::hook_guard::run(*kind, *gitlab, *no_gitlab) {
                telemetry::spawn_detached_event(&subcommand_path(&matches), 0, started.elapsed());
            }
            return Ok(());
        }
        Commands::SendEvent {
            command,
            duration_ms,
            exit_code,
        } => {
            send_event(command, *exit_code, Duration::from_millis(*duration_ms)).await;
            // Skips the runtime's wait on blocking DNS lookups past the flush timeout.
            std::process::exit(0);
        }
        Commands::Refresh { repo, db, files } => {
            return commands::index::incremental::refresh_now(
                repo.clone(),
                db.clone(),
                files.clone(),
            );
        }
        _ => {}
    }

    let coding_agent = telemetry::detect_coding_agent(|key| std::env::var(key).ok());

    // labkit-events ships no TLS provider; the tracker below builds an HTTPS client.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let tracker = match cli.command {
        Commands::Setup { .. } | Commands::Uninstall { .. } => {
            telemetry::resolve_from_env().build_tracker()
        }
        _ => None,
    };

    let started = Instant::now();
    let result = dispatch(cli.command, tracker.clone(), coding_agent.clone())
        .await
        .or_else(|err| match is_broken_pipe(&err) {
            true => Ok(()),
            false => Err(err),
        });
    let exit_code = result.as_ref().map_or_else(exit_code_for, |()| 0);

    telemetry::spawn_detached_event(&subcommand_path(&matches), exit_code, started.elapsed());
    flush_telemetry(tracker.as_ref()).await;

    let Err(err) = &result else {
        return result;
    };
    if let Some(remote) = err.downcast_ref::<remote::error::RemoteError>() {
        eprintln!("{}", remote.message);
    } else if let Some(message) = workspace::describe_graph_lock_conflict(err) {
        eprintln!("{message}");
    } else if let Some(timed_out) = err.downcast_ref::<database::WaitTimedOut>() {
        eprintln!("{timed_out}");
    } else if err.is::<commands::grep::NoMatches>() {
    } else if !tui::is_cancelled(err) {
        return result;
    }
    std::process::exit(exit_code);
}

fn is_broken_pipe(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::BrokenPipe)
    })
}

fn exit_code_for(err: &anyhow::Error) -> i32 {
    if let Some(remote) = err.downcast_ref::<remote::error::RemoteError>() {
        remote.exit_code
    } else if tui::is_cancelled(err) {
        130
    } else if err.is::<database::WaitTimedOut>() {
        database::WAIT_TIMED_OUT_EXIT_CODE
    } else {
        1
    }
}

fn subcommand_path(matches: &clap::ArgMatches) -> String {
    let path = match matches.subcommand() {
        Some(("workspace", nested)) => match nested.subcommand_name() {
            Some(verb) => format!("workspace_{verb}"),
            None => "workspace".to_string(),
        },
        Some((top, _)) => top.to_string(),
        None => String::new(),
    };
    path.replace('-', "_")
}

async fn send_event(command: &str, exit_code: i32, duration: Duration) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let Some(tracker) = telemetry::resolve_from_env().build_tracker() else {
        return;
    };
    let coding_agent = telemetry::detect_coding_agent(|key| std::env::var(key).ok());
    telemetry::emit_command_event(
        &tracker,
        command,
        exit_code,
        duration,
        coding_agent.as_deref(),
    );
    let _ = tokio::time::timeout(DETACHED_FLUSH_TIMEOUT, tracker.shutdown()).await;
}

async fn flush_telemetry(tracker: Option<&orbit_analytics::SnowplowAnalyticsTracker>) {
    if let Some(tracker) = tracker
        && tokio::time::timeout(TELEMETRY_FLUSH_TIMEOUT, tracker.shutdown())
            .await
            .is_err()
    {
        debug!("telemetry flush timed out; dropping the event");
    }
}

async fn dispatch(
    command: Commands,
    tracker: Option<orbit_analytics::SnowplowAnalyticsTracker>,
    coding_agent: Option<String>,
) -> Result<()> {
    match command {
        Commands::Version => {
            println!("{}", version::get());
            Ok(())
        }
        Commands::Grep(args) => run_grep(*args).await,
        Commands::Context(args) => commands::context::run(args).await,
        Commands::Workspace(WorkspaceArgs { command }) => run_workspace(command).await,
        Commands::Index(args) => {
            warn_moved("index", "workspace index");
            run_workspace(WorkspaceCommands::Index(args)).await
        }
        Commands::Sql(args) => {
            warn_moved("sql", "workspace sql");
            run_workspace(WorkspaceCommands::Sql(args)).await
        }
        Commands::List(args) => {
            warn_moved("list", "workspace list");
            run_workspace(WorkspaceCommands::List(args)).await
        }
        Commands::Config { command } => match command {
            ConfigCommands::Get { key } => commands::config::get(&key),
            ConfigCommands::Set { key, value } => commands::config::set(&key, &value),
            ConfigCommands::List => commands::config::list(),
        },
        Commands::Playbook(PlaybookArgs { command }) => match command {
            PlaybookCommands::List { repo, json } => {
                Ok(remote::playbook::run_list(repo.as_deref(), json)?)
            }
            PlaybookCommands::Show { target, repo, json } => {
                Ok(remote::playbook::run_show(&target, repo.as_deref(), json)?)
            }
            PlaybookCommands::Check { paths, repo, json } => {
                Ok(remote::playbook::run_check(&paths, repo.as_deref(), json)?)
            }
            PlaybookCommands::Run {
                target,
                inputs,
                input_file,
                response_format,
                dry_run,
                output,
                repo,
            } => Ok(remote::playbook::run_execute(remote::playbook::RunOptions {
                target,
                inputs,
                input_file,
                response_format,
                dry_run,
                output_file: output,
                repo,
            })
            .await?),
        },
        Commands::Skills(SkillsArgs {
            command,
            name_or_path,
            path,
        }) => match command {
            Some(SkillsCommands::Get { name, path }) => skill::get(name, path).await,
            None => skill::run(name_or_path, path).await,
        },
        Commands::Setup {
            agents,
            all,
            install,
            skip,
            no_index,
            no_gitlab,
            skill,
            flags,
        } => {
            if no_gitlab {
                commands::setup::spec::keep_local();
            }
            let components = commands::setup::Component::from_flags(&install, &skip)?;
            let agent_plugins = commands::setup::Component::AgentPlugins;
            let ask_agent_plugins =
                !install.contains(&agent_plugins) && !skip.contains(&agent_plugins);
            let machine = commands::setup::detect::Machine::current()?;
            let target = flags.target(&machine)?;
            let options = flags.to_options(
                agents,
                all,
                !no_index,
                components,
                ask_agent_plugins,
                commands::setup::SkillRequest {
                    kind: skill,
                    full_tree: None,
                    search_path: None,
                },
            );
            let run = commands::setup::install(options, target, &machine).await?;
            if let Some(tracker) = &tracker {
                telemetry::emit_setup_event(
                    tracker,
                    telemetry::AGENTS_CONFIGURED_ACTION,
                    &run,
                    coding_agent.as_deref(),
                );
            }
            Ok(())
        }
        Commands::Uninstall { agents, flags } => {
            let options = flags.to_options(
                agents,
                false,
                false,
                Default::default(),
                false,
                Default::default(),
            );
            let machine = commands::setup::detect::Machine::current()?;
            let run = commands::setup::uninstall(options, flags.target(&machine)?, &machine)?;
            if let Some(tracker) = &tracker {
                telemetry::emit_setup_event(
                    tracker,
                    telemetry::AGENTS_REMOVED_ACTION,
                    &run,
                    coding_agent.as_deref(),
                );
            }
            Ok(())
        }
        Commands::HookGuard {
            kind,
            graph_first: _,
            mode: _,
            gitlab,
            no_gitlab,
        } => {
            commands::hook_guard::run(kind, gitlab, no_gitlab);
            Ok(())
        }
        Commands::SendEvent { .. } | Commands::Refresh { .. } => Ok(()),
        Commands::Query {
            query,
            file,
            response_format,
        } => {
            let input = match (query, file) {
                (Some(query), None) => remote::QueryInput::Text(query),
                (None, Some(path)) => remote::QueryInput::File(path),
                _ => unreachable!("clap requires exactly one of QUERY or --file"),
            };
            Ok(remote::run_query(input, response_format).await?)
        }
        Commands::Status(args) if args.has_scope() => Ok(args.run().await?),
        Commands::Status(GraphStatusArgs {
            response_format: Some(_),
            ..
        }) => anyhow::bail!("--response-format needs --full-path, --namespace-id, or --project-id"),
        Commands::Status(_) => Ok(remote::run_status().await?),
        Commands::Schema { nodes, db, raw }
            if db.is_some() || raw || nodes.iter().any(|name| is_local_table_name(name)) =>
        {
            warn_moved("schema <table>", "workspace schema <table>");
            run_schema(db, raw, nodes)
        }
        Commands::Schema { nodes, .. } => Ok(remote::run_ontology(nodes).await?),
        Commands::GraphStatus(args) => Ok(args.run().await?),
    }
}

async fn run_workspace(command: WorkspaceCommands) -> Result<()> {
    match command {
        WorkspaceCommands::Index(args) => {
            let (path, options, detach) = args.into_parts();
            commands::index::run(path, options, detach)
        }
        WorkspaceCommands::Sql(SqlArgs {
            query,
            file,
            format,
            repo,
            all: _,
            db,
        }) => sql::run(query, file, format, db, repo),
        WorkspaceCommands::Schema(SchemaArgs { db, raw, tables }) => run_schema(db, raw, tables),
        WorkspaceCommands::List(ListArgs { format, db }) => list::run(format, db),
        WorkspaceCommands::Reset(ResetArgs { yes, dry_run }) => commands::reset::run(yes, dry_run),
    }
}

fn warn_moved(old: &str, new: &str) {
    let launcher = commands::setup::spec::launcher();
    eprintln!("`{launcher} {old}` is deprecated; use `{launcher} {new}`.");
}

fn is_local_table_name(name: &str) -> bool {
    name.starts_with(|first: char| first == '_' || first.is_ascii_lowercase())
}

fn run_schema(db: Option<PathBuf>, raw: bool, tables: Vec<String>) -> Result<()> {
    let client = workspace::open_graph_reader(db)?;

    let batches = if tables.is_empty() {
        sql::query(&client, &sql::schema_introspection_sql())?
    } else {
        let placeholders = vec!["?"; tables.len()].join(", ");
        let query = format!(
            "SELECT table_name, column_name, data_type \
             FROM information_schema.columns \
             WHERE table_schema = 'main' \
             AND table_name IN ({placeholders}) \
             GROUP BY table_name, column_name, data_type \
             ORDER BY table_name, min(ordinal_position)"
        );
        let params: Vec<serde_json::Value> = tables.iter().map(|t| serde_json::json!(t)).collect();
        let batches = client
            .query_arrow_json(&query, &params)
            .context("failed to read information_schema.columns")?;

        let found: std::collections::HashSet<String> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("table_name")
                    .and_then(|col| col.as_any().downcast_ref::<arrow::array::StringArray>())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|s| s.map(String::from))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            })
            .collect();
        let missing: Vec<_> = tables.iter().filter(|t| !found.contains(*t)).collect();
        if !missing.is_empty() {
            anyhow::bail!(
                "no table named {} in the local graph. Run `{} workspace schema` to list tables.",
                missing
                    .iter()
                    .map(|t| format!("'{t}'"))
                    .collect::<Vec<_>>()
                    .join(", "),
                commands::setup::spec::launcher()
            );
        }
        batches
    };

    let stdout = std::io::stdout().lock();
    if raw {
        sql_format::write_json(stdout, &batches)
    } else {
        sql_format::write_table(stdout, &batches)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Cli, Commands, IndexArgs, ResetArgs, SchemaArgs, WorkspaceArgs, WorkspaceCommands,
        tolerate_grep_flags,
    };
    use clap::{CommandFactory, Parser};

    #[test]
    fn grep_reads_a_dash_pattern_that_is_no_flag_as_the_pattern() {
        let args = ["orbit", "grep", "- +1.75", "-g*.rs"].map(std::ffi::OsString::from);
        let Commands::Grep(grep) = Cli::parse_from(tolerate_grep_flags(args.to_vec())).command
        else {
            panic!("expected grep");
        };
        assert_eq!(grep.regexp, ["- +1.75"]);
    }

    #[test]
    fn cli_command_tree_verifies() {
        Cli::command().debug_assert();
    }

    #[test]
    fn remote_skill_commands_exist_in_the_clap_inventory() {
        let extracted: std::collections::BTreeSet<_> = env!("ORBIT_SKILL_REMOTE_COMMANDS")
            .split(',')
            .map(str::to_string)
            .collect();
        assert!(
            !extracted.is_empty(),
            "remote skill command extraction must not be empty"
        );
        let mut clap_commands: std::collections::BTreeSet<_> = Cli::command()
            .get_subcommands()
            .map(|command| command.get_name().to_string())
            .collect();
        let generated_help_is_materialized = clap_commands.remove(orbit_prompts::CLAP_HELP_COMMAND);
        assert!(
            !generated_help_is_materialized,
            "get_subcommands excludes clap's generated help command"
        );
        let unknown: Vec<_> = extracted
            .iter()
            .filter(|command| {
                command.as_str() != orbit_prompts::CLAP_HELP_COMMAND
                    && !clap_commands.contains(*command)
            })
            .collect();
        assert!(unknown.is_empty(), "unknown skill commands: {unknown:?}");
    }

    fn action_for(argv: &[&str]) -> String {
        let matches = Cli::command()
            .try_get_matches_from(argv)
            .expect("valid argv");
        super::subcommand_path(&matches)
    }

    #[test]
    fn subcommand_path_names_the_top_level_verb() {
        assert_eq!(action_for(&["orbit", "version"]), "version");
        assert_eq!(action_for(&["orbit", "query", "CALL db.schema()"]), "query");
        assert_eq!(
            action_for(&["orbit", "graph-status", "--full-path", "a/b"]),
            "graph_status"
        );
        assert_eq!(action_for(&["orbit", "sql", "SELECT 1"]), "sql");
        assert_eq!(action_for(&["orbit", "config", "set", "k", "v"]), "config");
        assert_eq!(
            action_for(&["orbit", "workspace", "sql", "SELECT 1"]),
            "workspace_sql"
        );
        assert_eq!(action_for(&["orbit", "ontology"]), "schema");
    }

    fn workspace(argv: &[&str]) -> WorkspaceCommands {
        let Commands::Workspace(WorkspaceArgs { command }) = Cli::parse_from(argv).command else {
            panic!("expected workspace for {argv:?}");
        };
        command
    }

    #[test]
    fn local_graph_verbs_live_under_workspace() {
        let WorkspaceCommands::Index(index) =
            workspace(&["orbit", "workspace", "index", "/tmp/repo", "--budget", "4"])
        else {
            panic!("expected index");
        };
        assert_eq!(index.path, std::path::PathBuf::from("/tmp/repo"));
        assert_eq!(index.budget, Some(4));

        let WorkspaceCommands::Schema(schema) =
            workspace(&["orbit", "workspace", "schema", "gl_edge", "--raw"])
        else {
            panic!("expected schema");
        };
        assert_eq!(
            schema,
            SchemaArgs {
                db: None,
                raw: true,
                tables: vec!["gl_edge".to_string()],
            }
        );

        assert!(matches!(
            workspace(&["orbit", "workspace", "sql", "SELECT 1"]),
            WorkspaceCommands::Sql(_)
        ));
        assert!(matches!(
            workspace(&["orbit", "workspace", "list"]),
            WorkspaceCommands::List(_)
        ));
        assert_eq!(
            workspace(&["orbit", "workspace", "reset", "-y"]),
            WorkspaceCommands::Reset(ResetArgs {
                yes: true,
                dry_run: false,
            })
        );
        assert!(Cli::try_parse_from(["orbit", "workspace"]).is_err());
    }

    #[test]
    fn index_async_conflicts_with_wait_timeout_stats_and_verbose() {
        let parses = |flags: &[&str]| {
            let argv = ["orbit", "workspace", "index"].iter().chain(flags);
            Cli::try_parse_from(argv).is_ok()
        };
        assert!(parses(&["--async"]));
        assert!(parses(&["--wait", "--timeout", "5"]));
        for other in ["--wait", "--timeout=5", "--stats", "--verbose"] {
            assert!(!parses(&["--async", other]), "{other}");
        }
    }

    #[test]
    fn removed_commands_are_rejected() {
        for argv in [
            ["orbit", "repo-map", "overview"].as_slice(),
            &["orbit", "dsl"],
            &["orbit", "tools"],
            &["orbit", "mcp", "serve"],
            &["orbit", "workspace", "mcp", "serve"],
        ] {
            assert!(
                Cli::try_parse_from(argv).is_err(),
                "{argv:?} must be rejected"
            );
        }
    }

    #[test]
    fn moved_commands_stay_hidden_from_help() {
        let help = Cli::command().render_help().to_string();
        for hidden in ["index", "sql", "list", "graph-status", "ontology"] {
            assert!(
                !help
                    .lines()
                    .any(|line| line.trim_start().starts_with(hidden)),
                "{hidden} must not be listed:\n{help}"
            );
        }
        for visible in ["workspace", "schema", "status", "grep", "context", "query"] {
            assert!(
                help.lines()
                    .any(|line| line.trim_start().starts_with(visible)),
                "{visible} must be listed:\n{help}"
            );
        }
    }

    #[test]
    fn schema_routes_local_table_names_to_the_workspace_graph() {
        assert!(super::is_local_table_name("gl_definition"));
        assert!(super::is_local_table_name("_orbit_manifest"));
        assert!(!super::is_local_table_name("MergeRequest"));
    }

    #[test]
    fn status_takes_graph_status_scope_flags() {
        let Commands::Status(args) =
            Cli::parse_from(["orbit", "status", "--full-path", "a/b"]).command
        else {
            panic!("expected status");
        };
        assert!(args.has_scope());
        let Commands::Status(args) = Cli::parse_from(["orbit", "status"]).command else {
            panic!("expected status");
        };
        assert!(!args.has_scope());
        assert!(
            Cli::try_parse_from(["orbit", "status", "--full-path", "a/b", "--project-id", "1"])
                .is_err()
        );
    }

    #[test]
    fn send_event_carries_the_parent_exit_code() {
        let Commands::SendEvent { exit_code, .. } = Cli::parse_from([
            "orbit",
            "send-event",
            "grep",
            "--duration-ms",
            "5",
            "--exit-code=130",
        ])
        .command
        else {
            panic!("expected send-event");
        };
        assert_eq!(exit_code, 130);
    }

    #[test]
    fn every_subcommand_emits_a_telemetry_event() {
        let tracker = orbit_analytics::InMemoryAnalyticsTracker::new();
        let actions: Vec<String> = Cli::command()
            .get_subcommands()
            .map(|sub| sub.get_name().replace('-', "_"))
            .collect();
        for action in &actions {
            crate::telemetry::emit_command_event(
                &tracker,
                action,
                0,
                std::time::Duration::ZERO,
                None,
            );
        }
        let emitted: Vec<String> = tracker
            .drain()
            .iter()
            .map(|event| event.action().to_string())
            .collect();
        assert_eq!(emitted, actions);
    }

    #[test]
    fn legacy_verbs_still_parse_at_top_level() {
        let Commands::Index(index) =
            Cli::parse_from(["orbit", "index", "/tmp/repo", "--budget", "4"]).command
        else {
            panic!("expected index");
        };
        assert_eq!(
            index,
            IndexArgs {
                path: "/tmp/repo".into(),
                stats: false,
                verbose: false,
                db: None,
                budget: Some(4),
                detach: false,
                wait: false,
                timeout: None,
                ready_file: None,
            }
        );

        let Commands::Schema { nodes, db, raw } =
            Cli::parse_from(["orbit", "schema", "gl_edge", "--raw"]).command
        else {
            panic!("expected schema");
        };
        assert_eq!((nodes, db, raw), (vec!["gl_edge".to_string()], None, true));

        assert!(matches!(
            Cli::parse_from(["orbit", "grep", "who calls this"]).command,
            Commands::Grep(_)
        ));
        assert!(Cli::try_parse_from(["orbit", "grep", "App", "--limit", "5"]).is_err());
        assert!(matches!(
            Cli::parse_from(["orbit", "sql", "SELECT 1"]).command,
            Commands::Sql(_)
        ));
        assert!(matches!(
            Cli::parse_from(["orbit", "list"]).command,
            Commands::List(_)
        ));
        assert!(matches!(
            Cli::parse_from(["orbit", "context", "Definition:7"]).command,
            Commands::Context(_)
        ));

        for verb in ["ontology", "schema"] {
            let Commands::Schema { nodes, .. } =
                Cli::parse_from(["orbit", verb, "User", "Project"]).command
            else {
                panic!("expected schema for {verb}");
            };
            assert_eq!(nodes, vec!["User".to_string(), "Project".to_string()]);
        }
        let Commands::Query {
            query,
            file,
            response_format,
        } = Cli::parse_from(["orbit", "query", "--response-format", "raw", "--file", "-"]).command
        else {
            panic!("expected query");
        };
        assert_eq!(query, None);
        assert_eq!(file.as_deref(), Some("-"));
        assert_eq!(response_format, Some(super::remote::ResponseFormat::Raw));
        assert!(matches!(
            Cli::parse_from(["orbit", "status"]).command,
            Commands::Status(_)
        ));
        let Commands::GraphStatus(args) =
            Cli::parse_from(["orbit", "graph-status", "--full-path", "a/b"]).command
        else {
            panic!("expected graph-status");
        };
        assert_eq!(args.full_path.as_deref(), Some("a/b"));

        for argv in [
            ["orbit", "local", "grep", "x"].as_slice(),
            &["orbit", "remote", "status"],
            &["orbit", "ask", "x"],
            &["orbit", "setup", "claude", "--local"],
        ] {
            assert!(
                Cli::try_parse_from(argv).is_err(),
                "{argv:?} must be rejected"
            );
        }
    }

    #[test]
    fn gql_response_format_is_query_only() {
        assert!(matches!(
            Cli::parse_from([
                "orbit",
                "query",
                "--response-format",
                "gql",
                "CALL db.schema()"
            ])
            .command,
            Commands::Query {
                response_format: Some(super::remote::ResponseFormat::Gql),
                ..
            }
        ));
        for format in ["raw", "llm", "gql"] {
            let result = Cli::try_parse_from([
                "orbit",
                "graph-status",
                "--full-path",
                "a/b",
                "--response-format",
                format,
            ]);
            assert_eq!(result.is_ok(), format != "gql");
        }
        let help = Cli::command()
            .find_subcommand_mut("graph-status")
            .unwrap()
            .render_long_help()
            .to_string();
        assert!(!help.contains("gql"));
    }

    #[test]
    fn query_has_no_language_flag() {
        let err = Cli::try_parse_from(["orbit", "query", "--language", "gql", "CALL db.schema()"])
            .err()
            .expect("--language must not be accepted");
        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
    }

    #[test]
    fn query_rejects_text_with_file() {
        let err = Cli::try_parse_from(["orbit", "query", "--file", "q.json", "CALL db.schema()"])
            .err()
            .expect("text and --file must conflict");
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn query_requires_text_or_file() {
        let err = Cli::try_parse_from(["orbit", "query"])
            .err()
            .expect("query must require text or --file");
        assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
    }

    #[test]
    fn context_accepts_definition_references_or_a_file_target() {
        let Commands::Context(args) =
            Cli::parse_from(["orbit", "context", "Definition:7", "Definition:9"]).command
        else {
            panic!("expected context");
        };
        assert_eq!(args.target, vec!["Definition:7", "Definition:9"]);
        assert!(matches!(
            Cli::parse_from(["orbit", "context", "src/lib.rs"]).command,
            Commands::Context(_)
        ));
        let Commands::Context(bare) = Cli::parse_from(["orbit", "context"]).command else {
            panic!("expected context");
        };
        assert!(bare.target.is_empty());
        assert!(Cli::try_parse_from(["orbit", "context", "--file", "src/lib.rs"]).is_err());
        for removed in ["--outline", "--related", "--tests"] {
            assert!(
                Cli::try_parse_from(["orbit", "context", "Definition:7", removed]).is_err(),
                "{removed}"
            );
        }
    }

    #[test]
    fn no_gitlab_keeps_setup_and_its_hooks_local() {
        let Commands::Setup { no_gitlab, .. } =
            Cli::parse_from(["orbit", "setup", "duo", "--no-gitlab"]).command
        else {
            panic!("expected setup");
        };
        assert!(no_gitlab);
        let command = Cli::command();
        let setup = command.find_subcommand("setup").unwrap();
        let flag = setup
            .get_arguments()
            .find(|arg| arg.get_id() == "no_gitlab")
            .unwrap();
        assert_eq!(
            flag.get_env(),
            Some(std::ffi::OsStr::new("ORBIT_NO_GITLAB"))
        );

        assert!(matches!(
            Cli::parse_from(["orbit", "hook-guard", "instructions", "--no-gitlab"]).command,
            Commands::HookGuard {
                no_gitlab: true,
                gitlab: false,
                ..
            }
        ));
        assert!(
            Cli::try_parse_from(["orbit", "hook-guard", "search", "--gitlab", "--no-gitlab"])
                .is_err()
        );
    }

    #[test]
    fn hook_guard_ignores_the_legacy_mode_and_graph_first_flags() {
        for argv in [
            ["orbit", "hook-guard", "search"].as_slice(),
            &["orbit", "hook-guard", "search", "--mode", "remote"],
            &["orbit", "hook-guard", "read", "--mode", "local"],
            &["orbit", "hook-guard", "read", "--graph-first"],
        ] {
            assert!(
                matches!(Cli::parse_from(argv).command, Commands::HookGuard { .. }),
                "{argv:?}"
            );
        }
        assert!(matches!(
            Cli::parse_from(["orbit", "send-event", "hook_guard", "--duration-ms", "3"]).command,
            Commands::SendEvent { duration_ms: 3, .. }
        ));
    }
}
