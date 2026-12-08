use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use serde::Deserialize;
use serde_json::Value;

const PROCESS_DEADLINE: Duration = Duration::from_secs(300);

pub fn orbit_bin() -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    exe.ancestors()
        .map(|dir| dir.join("orbit"))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| panic!("orbit not found above {}", exe.display()))
}

pub fn run_dir(dir: &Path) {
    let mut files = Vec::new();
    crate::scenario::discover(dir, &mut files);
    files.sort();
    let filter = std::env::var("CLI_CASE").unwrap_or_default();
    let cases: Vec<(String, Case)> = files
        .iter()
        .flat_map(|file| {
            let stem = file.strip_prefix(dir).unwrap().display().to_string();
            crate::scenario::read_cases::<Case>(file)
                .into_iter()
                .map(move |(label, case)| (format!("{stem}: {}", label.unwrap_or_default()), case))
        })
        .filter(|(label, _)| label.contains(&filter))
        .collect();
    assert!(!cases.is_empty(), "no cases match CLI_CASE={filter:?}");

    let next = AtomicUsize::new(0);
    let failures = Mutex::new(Vec::new());
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get().min(8));
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                while let Some((label, case)) = cases.get(next.fetch_add(1, Ordering::Relaxed)) {
                    if let Some(reason) = case.skip_reason() {
                        eprintln!("SKIP {label}: {reason}");
                        continue;
                    }
                    let began = Instant::now();
                    match Run::new(case).and_then(|mut run| run.steps(case)) {
                        Ok(()) => eprintln!("PASS {label} ({:.1?})", began.elapsed()),
                        Err(error) => {
                            eprintln!("FAIL {label}");
                            failures.lock().unwrap().push(format!("{label}\n{error}"));
                        }
                    }
                }
            });
        }
    });
    let failures = failures.into_inner().unwrap();
    assert!(
        failures.is_empty(),
        "{} of {} CLI case(s) failed:\n\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n\n")
    );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    #[allow(dead_code)]
    name: String,
    known_gap: Option<String>,
    os: Option<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    files: Option<Value>,
    git: Option<GitSetup>,
    steps: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum GitSetup {
    Init,
}

impl Case {
    fn skip_reason(&self) -> Option<String> {
        self.known_gap.clone().or_else(|| {
            self.os
                .as_ref()
                .filter(|os| *os != std::env::consts::OS)
                .map(|os| format!("runs on {os} only"))
        })
    }
}

type Files = BTreeMap<Bytes, Option<FileBody>>;

#[derive(Deserialize)]
#[serde(untagged)]
enum FileBody {
    Text(Bytes),
    Timed(TimedFile),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TimedFile {
    content: Bytes,
    mtime: Dur,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    id: Option<String>,
    #[serde(rename = "$")]
    shell: Option<String>,
    spawn: Option<String>,
    wait: Option<String>,
    files: Option<Files>,
    hold: Option<String>,
    lock: Option<String>,
    #[serde(default)]
    shared: bool,
    #[serde(default)]
    listen: bool,
    duckdb: Option<String>,
    sql: Option<String>,
    query: Option<String>,
    #[serde(default)]
    read_only: bool,
    release: Option<String>,
    after: Option<Dur>,
    cwd: Option<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    stdin: Option<Bytes>,
    #[serde(default)]
    exit: Exit,
    retry: Option<Dur>,
    #[serde(default = "once")]
    repeat: usize,
    stdout: Option<Text>,
    stderr: Option<Text>,
    output: Option<Text>,
    rows: Option<Rows>,
    #[serde(default)]
    json: BTreeMap<String, Value>,
    #[serde(default)]
    has: Vec<Value>,
    #[serde(default)]
    at_least: BTreeMap<String, f64>,
    same_as: Option<String>,
    took_at_least: Option<Dur>,
}

fn once() -> usize {
    1
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Text {
    Exact(Bytes),
    All(Vec<Bytes>),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Rows {
    Count(usize),
    Exact(Vec<Value>),
}

#[derive(Deserialize, Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
#[serde(from = "String")]
struct Bytes(Vec<u8>);

impl From<String> for Bytes {
    fn from(text: String) -> Self {
        let Some(inner) = text.strip_prefix("b\"").and_then(|t| t.strip_suffix('"')) else {
            return Self(text.into_bytes());
        };
        let mut out = Vec::new();
        let mut rest = inner.as_bytes();
        while let Some((&byte, tail)) = rest.split_first() {
            let hex = match tail {
                [b'x', hi, lo, ..] if byte == b'\\' => std::str::from_utf8(&[*hi, *lo])
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok()),
                _ => None,
            };
            out.push(hex.unwrap_or(byte));
            rest = if hex.is_some() { &tail[3..] } else { tail };
        }
        Self(out)
    }
}

impl Bytes {
    fn shown(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.0)
    }
}

#[derive(Deserialize)]
#[serde(try_from = "String")]
struct Dur(Duration);

impl TryFrom<String> for Dur {
    type Error = std::num::ParseFloatError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        let text = text.trim_start_matches('+');
        let (number, scale) = match text.strip_suffix("ms") {
            Some(ms) => (ms, 0.001),
            None => (text.strip_suffix('s').unwrap_or(text), 1.0),
        };
        Ok(Self(Duration::from_secs_f64(
            number.parse::<f64>()? * scale,
        )))
    }
}

#[derive(Deserialize, Clone, Copy)]
#[serde(untagged)]
enum Exit {
    Code(i32),
    Any(Nonzero),
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Nonzero {
    Nonzero,
}

impl Default for Exit {
    fn default() -> Self {
        Self::Code(0)
    }
}

#[derive(Clone, Default)]
struct Outcome {
    code: Option<i32>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    elapsed: Duration,
}

impl<T: Into<Vec<u8>>, E: std::fmt::Display> From<Result<T, E>> for Outcome {
    fn from(result: Result<T, E>) -> Self {
        match result {
            Ok(stdout) => Self {
                code: Some(0),
                stdout: stdout.into(),
                ..Self::default()
            },
            Err(error) => Self {
                code: Some(1),
                stderr: error.to_string().into_bytes(),
                ..Self::default()
            },
        }
    }
}

impl Outcome {
    fn json(&self) -> Result<Value, String> {
        serde_json::from_slice(&self.stdout)
            .map_err(|e| format!("stdout is not one JSON value: {e}"))
    }

    fn describe(&self) -> String {
        let clip = |bytes: &[u8]| {
            String::from_utf8_lossy(bytes)
                .chars()
                .take(6000)
                .collect::<String>()
        };
        format!(
            "exit: {:?}\nstdout:\n{}\nstderr:\n{}",
            self.code,
            clip(&self.stdout),
            clip(&self.stderr)
        )
    }
}

struct Proc {
    child: Child,
    began: Instant,
    stdout: JoinHandle<Vec<u8>>,
    stderr: JoinHandle<Vec<u8>>,
}

impl Proc {
    fn start(mut command: Command, stdin: Option<&Bytes>) -> Result<Self, String> {
        let input = if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        };
        command
            .stdin(input)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let began = Instant::now();
        let mut child = command
            .spawn()
            .map_err(|e| format!("spawn {command:?}: {e}"))?;
        if let Some(input) = stdin {
            let mut pipe = child.stdin.take().unwrap();
            pipe.write_all(&input.0).map_err(|e| e.to_string())?;
        }
        let drain = |mut pipe: Box<dyn Read + Send>| {
            std::thread::spawn(move || {
                let mut buffer = Vec::new();
                let _ = pipe.read_to_end(&mut buffer);
                buffer
            })
        };
        Ok(Self {
            stdout: drain(Box::new(child.stdout.take().unwrap())),
            stderr: drain(Box::new(child.stderr.take().unwrap())),
            child,
            began,
        })
    }

    fn kill(&mut self) {
        let _ = Command::new("kill")
            .args(["-KILL", &format!("-{}", self.child.id())])
            .status();
        let _ = self.child.kill();
    }

    fn finish(mut self) -> Outcome {
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            if self.began.elapsed() > PROCESS_DEADLINE {
                self.kill();
                break self.child.wait().unwrap();
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        Outcome {
            code: status.code(),
            stdout: self.stdout.join().unwrap(),
            stderr: self.stderr.join().unwrap(),
            elapsed: self.began.elapsed(),
        }
    }
}

enum Held {
    Lock(#[expect(dead_code, reason = "held until dropped")] std::fs::File),
    Db(duckdb_client::DuckDbClient),
    Listen(std::net::TcpListener),
}

struct Run {
    _tmp: tempfile::TempDir,
    vars: HashMap<&'static str, String>,
    bin_dir: String,
    env: BTreeMap<String, String>,
    outputs: HashMap<String, Outcome>,
    spawned: HashMap<String, VecDeque<Proc>>,
    held: HashMap<String, Held>,
    releases: Vec<JoinHandle<()>>,
}

impl Drop for Run {
    fn drop(&mut self) {
        for proc in self.spawned.values_mut().flatten() {
            proc.kill();
        }
        for release in self.releases.drain(..) {
            let _ = release.join();
        }
    }
}

impl Run {
    fn new(case: &Case) -> Result<Self, String> {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = dunce::canonicalize(tmp.path()).unwrap();
        for name in ["repo", "data", "home"] {
            std::fs::create_dir_all(root.join(name)).unwrap();
        }
        std::fs::write(
            root.join("home/.gitconfig"),
            "[user]\n\tname = Test\n\temail = test@test.com\n[init]\n\tdefaultBranch = main\n",
        )
        .unwrap();
        let orbit = orbit_bin();
        let bin_dir = orbit.parent().unwrap().to_path_buf();
        let dir = |name: &str| root.join(name).display().to_string();
        let vars = HashMap::from([
            ("TMP", root.display().to_string()),
            ("REPO", dir("repo")),
            ("DATA", dir("data")),
            ("HOME", dir("home")),
            ("PID", std::process::id().to_string()),
            ("PATH", std::env::var("PATH").unwrap_or_default()),
            ("DEPS", bin_dir.join("deps").display().to_string()),
        ]);
        let defaults = [
            ("PATH", "$PATH"),
            ("HOME", "$HOME"),
            ("TMPDIR", "$TMP"),
            ("ORBIT_DATA_DIR", "$DATA"),
            ("ORBIT_TELEMETRY_DISABLED", "1"),
            ("XDG_CACHE_HOME", "$TMP/cache"),
            ("GIT_CEILING_DIRECTORIES", "$TMP"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("DYLD_LIBRARY_PATH", "$DEPS"),
            ("LD_LIBRARY_PATH", "$DEPS"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));
        let mut run = Self {
            _tmp: tmp,
            vars,
            bin_dir: bin_dir.display().to_string(),
            env: BTreeMap::new(),
            outputs: HashMap::new(),
            spawned: HashMap::new(),
            held: HashMap::new(),
            releases: Vec::new(),
        };
        let env: BTreeMap<String, String> = defaults.into_iter().chain(case.env.clone()).collect();
        run.env = env
            .into_iter()
            .map(|(k, v)| Ok((k, run.template(&v)?)))
            .collect::<Result<_, String>>()?;
        if let Some(files) = &case.files {
            run.write(&run.decode(files)?)?;
        }
        if case.git.is_some() {
            let init =
                serde_json::json!({ "$": "git init -q && git add -A && git commit -qm initial" });
            run.step(&run.decode(&init)?)?;
        }
        Ok(run)
    }

    fn steps(&mut self, case: &Case) -> Result<(), String> {
        for (index, raw) in case.steps.iter().enumerate() {
            let shown = serde_json::to_string(raw).unwrap_or_default();
            self.decode(raw)
                .and_then(|step| self.step(&step))
                .map_err(|e| format!("step {index} {shown}\n{e}"))?;
        }
        Ok(())
    }

    fn step(&mut self, step: &Step) -> Result<(), String> {
        for _ in 0..step.repeat {
            let deadline = step.retry.as_ref().map(|d| Instant::now() + d.0);
            let outcome = loop {
                let Some(outcome) = self.execute(step)? else {
                    break None;
                };
                match self.check(step, &outcome) {
                    Ok(()) => break Some(outcome),
                    Err(_) if deadline.is_some_and(|d| Instant::now() < d) => {
                        if let Some(name) = &step.hold {
                            self.held.remove(name);
                        }
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    Err(error) => return Err(format!("{error}\n{}", outcome.describe())),
                }
            };
            if let (Some(outcome), Some(id)) = (outcome, step.id.as_ref().or(step.wait.as_ref())) {
                self.outputs.insert(id.clone(), outcome);
            }
        }
        Ok(())
    }

    fn decode<T: serde::de::DeserializeOwned>(&self, raw: &Value) -> Result<T, String> {
        serde_json::from_value(self.expand(raw)?).map_err(|e| e.to_string())
    }

    fn expand(&self, value: &Value) -> Result<Value, String> {
        Ok(match value {
            Value::String(text) => Value::String(self.template(text)?),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|v| self.expand(v))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| Ok((self.template(k)?, self.expand(v)?)))
                    .collect::<Result<_, String>>()?,
            ),
            other => other.clone(),
        })
    }

    fn template(&self, text: &str) -> Result<String, String> {
        let mut out = String::new();
        let mut rest = text;
        while let Some(at) = rest.find(['$', '{']) {
            out.push_str(&rest[..at]);
            rest = &rest[at..];
            if let Some(inner) = rest.strip_prefix("{{") {
                let end = inner.find("}}").ok_or("unclosed {{")?;
                let (id, path) = inner[..end].split_once(':').unwrap_or((&inner[..end], ""));
                let outcome = self
                    .outputs
                    .get(id)
                    .ok_or_else(|| format!("no output named {id}"))?;
                match path {
                    "" => out
                        .push_str(String::from_utf8_lossy(&outcome.stdout).trim_end_matches('\n')),
                    path => match json_at(&outcome.json()?, path)? {
                        Value::String(s) => out.push_str(s),
                        other => out.push_str(&other.to_string()),
                    },
                }
                rest = &inner[end + 2..];
                continue;
            }
            let name_len = rest[1..]
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(rest.len() - 1);
            match self
                .vars
                .get(&rest[1..1 + name_len])
                .filter(|_| rest.starts_with('$'))
            {
                Some(value) => {
                    out.push_str(value);
                    rest = &rest[1 + name_len..];
                }
                None => {
                    out.push_str(&rest[..1]);
                    rest = &rest[1..];
                }
            }
        }
        out.push_str(rest);
        Ok(out)
    }

    fn command(&self, step: &Step, script: &str) -> Command {
        let mut env = self.env.clone();
        env.extend(step.env.clone());
        let path = format!(
            "{}:{}",
            self.bin_dir,
            env.remove("PATH").unwrap_or_default()
        );
        let mut command = Command::new("/bin/sh");
        command
            .args(["-ec", script])
            .env_clear()
            .envs(env)
            .env("PATH", path)
            .current_dir(step.cwd.as_ref().unwrap_or(&self.vars["REPO"]))
            .process_group(0);
        command
    }

    fn write(&self, files: &Files) -> Result<(), String> {
        for (path, body) in files {
            let path = Path::new(&self.vars["REPO"]).join(OsStr::from_bytes(&path.0));
            let error = |e: std::io::Error| format!("{}: {e}", path.display());
            let Some(body) = body else {
                match std::fs::symlink_metadata(&path).map_err(error)?.is_dir() {
                    true => std::fs::remove_dir_all(&path),
                    false => std::fs::remove_file(&path),
                }
                .map_err(error)?;
                continue;
            };
            let (content, mtime) = match body {
                FileBody::Text(content) => (content, None),
                FileBody::Timed(timed) => (&timed.content, Some(timed.mtime.0)),
            };
            std::fs::create_dir_all(path.parent().unwrap()).map_err(error)?;
            std::fs::write(&path, &content.0).map_err(error)?;
            if let Some(offset) = mtime {
                std::fs::File::options()
                    .write(true)
                    .open(&path)
                    .and_then(|file| file.set_modified(SystemTime::now() + offset))
                    .map_err(error)?;
            }
        }
        Ok(())
    }

    fn execute(&mut self, step: &Step) -> Result<Option<Outcome>, String> {
        let began = Instant::now();
        let mut outcome: Outcome = if let Some(script) = &step.shell {
            let proc = Proc::start(self.command(step, script), step.stdin.as_ref())?;
            match &step.spawn {
                Some(name) => {
                    self.spawned
                        .entry(name.clone())
                        .or_default()
                        .push_back(proc);
                    return Ok(None);
                }
                None => proc.finish(),
            }
        } else if let Some(name) = &step.wait {
            self.spawned
                .get_mut(name)
                .and_then(VecDeque::pop_front)
                .ok_or_else(|| format!("nothing spawned as {name}"))?
                .finish()
        } else if let Some(files) = &step.files {
            self.write(files).map(|()| "").into()
        } else if let Some(name) = &step.hold {
            let held = self.acquire(step);
            if let Ok(Held::Listen(listener)) = &held {
                let url = format!("http://{}", listener.local_addr().unwrap());
                self.outputs
                    .insert(name.clone(), Ok::<_, String>(url).into());
            }
            held.map(|held| {
                self.held.insert(name.clone(), held);
                ""
            })
            .into()
        } else if let Some(name) = &step.release {
            self.release(name, step)?
        } else if let Some(target) = &step.duckdb {
            match self.held.get(target) {
                Some(Held::Db(client)) => duckdb(client, step),
                Some(_) => return Err(format!("{target} is not a database")),
                None => open_db(target, step.read_only).and_then(|client| duckdb(&client, step)),
            }
            .into()
        } else {
            return Err("step has no action".into());
        };
        if outcome.elapsed.is_zero() {
            outcome.elapsed = began.elapsed();
        }
        Ok(Some(outcome))
    }

    fn acquire(&self, step: &Step) -> Result<Held, String> {
        if let Some(path) = &step.lock {
            let file = std::fs::File::options()
                .read(true)
                .write(true)
                .open(path)
                .map_err(|e| format!("{path}: {e}"))?;
            let locked = match step.shared {
                true => file.try_lock_shared(),
                false => file.try_lock(),
            };
            locked.map(|()| Held::Lock(file)).map_err(|e| e.to_string())
        } else if let Some(path) = &step.duckdb {
            open_db(path, step.read_only).map(Held::Db)
        } else if step.listen {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            Ok(Held::Listen(listener))
        } else {
            Err("hold needs lock, duckdb, or listen".into())
        }
    }

    fn release(&mut self, name: &str, step: &Step) -> Result<Outcome, String> {
        if let Some(mut proc) = self.spawned.get_mut(name).and_then(VecDeque::pop_front) {
            proc.kill();
            return Ok(Outcome {
                code: Some(0),
                ..proc.finish()
            });
        }
        let held = self
            .held
            .remove(name)
            .ok_or_else(|| format!("nothing held or spawned as {name}"))?;
        let stdout = match (held, &step.after) {
            (Held::Listen(listener), _) => std::iter::from_fn(|| listener.accept().ok())
                .count()
                .to_string(),
            (held, Some(delay)) => {
                let delay = delay.0;
                self.releases.push(std::thread::spawn(move || {
                    std::thread::sleep(delay);
                    drop(held);
                }));
                String::new()
            }
            (_, None) => String::new(),
        };
        Ok(Ok::<_, String>(stdout).into())
    }

    fn check(&self, step: &Step, outcome: &Outcome) -> Result<(), String> {
        let exited = match step.exit {
            Exit::Code(code) => outcome.code == Some(code),
            Exit::Any(Nonzero::Nonzero) => outcome.code != Some(0),
        };
        expect(exited, "unexpected exit".into())?;
        let output = [&outcome.stdout[..], &outcome.stderr[..]].concat();
        for (name, want, text) in [
            ("stdout", &step.stdout, &outcome.stdout),
            ("stderr", &step.stderr, &outcome.stderr),
            ("output", &step.output, &output),
        ] {
            if let Some(want) = want {
                check_text(text, want).map_err(|e| format!("{name}: {e}"))?;
            }
        }
        if step.rows.is_some()
            || !step.json.is_empty()
            || !step.has.is_empty()
            || !step.at_least.is_empty()
        {
            check_json(step, &outcome.json()?)?;
        }
        if let Some(id) = &step.same_as {
            let other = self
                .outputs
                .get(id)
                .ok_or_else(|| format!("no output named {id}"))?;
            expect(
                other.stdout == outcome.stdout,
                format!("stdout differs from {id}:\n{}", other.describe()),
            )?;
        }
        if let Some(min) = &step.took_at_least {
            expect(
                outcome.elapsed >= min.0,
                format!("took {:?}", outcome.elapsed),
            )?;
        }
        Ok(())
    }
}

fn expect(holds: bool, what: String) -> Result<(), String> {
    if holds { Ok(()) } else { Err(what) }
}

fn regex(pattern: &str) -> Result<regex::bytes::Regex, String> {
    regex::bytes::Regex::new(pattern).map_err(|e| e.to_string())
}

fn check_text(text: &[u8], want: &Text) -> Result<(), String> {
    match want {
        Text::Exact(want) => {
            let wild = want.0.windows(4).any(|w| w == b"[..]")
                || want.0.split(|&b| b == b'\n').any(|line| line == b"...");
            let holds = match wild {
                true => regex(&wildcard(&want.shown()))?.is_match(text),
                false => want.0 == text,
            };
            expect(holds, format!("expected\n{}", want.shown()))
        }
        Text::All(items) => items.iter().try_for_each(|item| {
            let (negate, body) = match item.0.strip_prefix(b"!") {
                Some(body) => (true, body),
                None => (false, &item.0[..]),
            };
            let found = match body.strip_prefix(b"/").and_then(|b| b.strip_suffix(b"/")) {
                Some(pattern) => regex(&String::from_utf8_lossy(pattern))?.is_match(text),
                None => body.is_empty() || text.windows(body.len()).any(|w| w == body),
            };
            expect(found != negate, format!("fails {}", item.shown()))
        }),
    }
}

fn wildcard(want: &str) -> String {
    let lines: Vec<&str> = want.split_inclusive('\n').collect();
    let mut pattern = String::from(r"(?s)\A");
    for (index, line) in lines.iter().enumerate() {
        if line.trim_end_matches('\n') == "..." {
            pattern.push_str(match index + 1 == lines.len() {
                true => ".*",
                false => r"(?:[^\n]*\n)*",
            });
            continue;
        }
        let parts: Vec<String> = line.split("[..]").map(regex::escape).collect();
        pattern.push_str(&parts.join(r"[^\n]*"));
    }
    pattern.push_str(r"\z");
    pattern
}

fn check_json(step: &Step, value: &Value) -> Result<(), String> {
    let rows = || value.as_array().ok_or("stdout is not a JSON array");
    match &step.rows {
        Some(Rows::Count(count)) => {
            let have = rows()?.len();
            expect(have == *count, format!("{have} rows"))?;
        }
        Some(Rows::Exact(want)) => {
            let have = rows()?;
            let same = have.len() == want.len()
                && have
                    .iter()
                    .zip(want)
                    .all(|(have, want)| match (have, want) {
                        (_, Value::Object(_)) => have == want,
                        (Value::Object(row), want) => {
                            row.len() == 1 && row.values().all(|v| v == want)
                        }
                        _ => false,
                    });
            expect(
                same,
                format!("rows differ from {}", Value::Array(want.clone())),
            )?;
        }
        None => {}
    }
    for (path, want) in &step.json {
        let have = json_at(value, path)?;
        let holds = match want
            .as_str()
            .and_then(|w| w.strip_prefix('/')?.strip_suffix('/'))
        {
            Some(pattern) => {
                let text = have
                    .as_str()
                    .map_or_else(|| have.to_string(), str::to_string);
                regex(pattern)?.is_match(text.as_bytes())
            }
            None => have == want,
        };
        expect(holds, format!("{path} = {have}"))?;
    }
    for want in &step.has {
        let found = rows()?.iter().any(|row| subset(want, row));
        expect(found, format!("no row matches {want}"))?;
    }
    for (path, min) in &step.at_least {
        let have = json_at(value, path)?;
        expect(
            have.as_f64().is_some_and(|h| h >= *min),
            format!("{path} = {have}"),
        )?;
    }
    Ok(())
}

fn subset(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Object(want), Value::Object(have)) => want
            .iter()
            .all(|(k, v)| have.get(k).is_some_and(|a| subset(v, a))),
        _ => expected == actual,
    }
}

fn json_at<'a>(value: &'a Value, path: &str) -> Result<&'a Value, String> {
    path.split('.')
        .filter(|p| !p.is_empty())
        .try_fold(value, |value, part| {
            match part.parse::<usize>() {
                Ok(index) => value.get(index),
                Err(_) => value.get(part),
            }
            .ok_or_else(|| format!("no {path} in {value}"))
        })
}

fn open_db(path: &str, read_only: bool) -> Result<duckdb_client::DuckDbClient, String> {
    let path = Path::new(path);
    let mode = match read_only {
        true => duckdb_client::OpenMode::ReadOnly(path),
        false => duckdb_client::OpenMode::ReadWrite(path),
    };
    duckdb_client::DuckDbClient::open(mode).map_err(|e| e.to_string())
}

fn duckdb(client: &duckdb_client::DuckDbClient, step: &Step) -> Result<String, String> {
    if let Some(sql) = &step.sql {
        client.initialize_schema(sql).map_err(|e| e.to_string())?;
    }
    let Some(query) = &step.query else {
        return Ok(String::new());
    };
    let batches = client.query_arrow(query).map_err(|e| e.to_string())?;
    let mut out = String::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| arrow::util::display::array_value_to_string(column, row).unwrap())
                .collect();
            out.push_str(&cells.join("\t"));
            out.push('\n');
        }
    }
    Ok(out)
}
