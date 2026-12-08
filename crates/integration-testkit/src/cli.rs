use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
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
    #[serde(default)]
    fixtures: Vec<Value>,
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
        if let Some(gap) = &self.known_gap {
            return Some(gap.clone());
        }
        self.os
            .as_ref()
            .filter(|os| *os != std::env::consts::OS)
            .map(|os| format!("runs on {os} only"))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileSpec {
    path: Bytes,
    #[serde(default)]
    content: Bytes,
    mtime: Option<Dur>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Step {
    id: Option<String>,
    run: Option<Vec<String>>,
    sh: Option<String>,
    spawn: Option<String>,
    wait: Option<String>,
    kill: Option<String>,
    modify: Option<Vec<FileSpec>>,
    delete: Option<Vec<Bytes>>,
    hold: Option<String>,
    lock: Option<String>,
    #[serde(default)]
    shared: bool,
    listen: Option<bool>,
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
    #[serde(default)]
    assert: Vec<BTreeMap<String, Value>>,
    retry: Option<Dur>,
}

#[derive(Default, Clone)]
struct Bytes(Vec<u8>);

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        let Some(inner) = text.strip_prefix("b\"").and_then(|t| t.strip_suffix('"')) else {
            return Ok(Self(text.into_bytes()));
        };
        let mut out = Vec::new();
        let mut rest = inner.as_bytes();
        while let Some((&byte, tail)) = rest.split_first() {
            match tail {
                [b'x', hi, lo, tail @ ..] if byte == b'\\' => {
                    let hex = std::str::from_utf8(&[*hi, *lo]).unwrap().to_string();
                    out.push(u8::from_str_radix(&hex, 16).map_err(serde::de::Error::custom)?);
                    rest = tail;
                }
                _ => {
                    out.push(byte);
                    rest = tail;
                }
            }
        }
        Ok(Self(out))
    }
}

impl Bytes {
    fn path(&self, base: &Path) -> PathBuf {
        base.join(OsStr::from_bytes(&self.0))
    }
}

struct Dur(Duration);

impl<'de> Deserialize<'de> for Dur {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        let text = text.trim_start_matches('+');
        let (number, scale) = match text.strip_suffix("ms") {
            Some(ms) => (ms, 0.001),
            None => (text.strip_suffix('s').unwrap_or(text), 1.0),
        };
        let seconds: f64 = number.parse().map_err(serde::de::Error::custom)?;
        Ok(Self(Duration::from_secs_f64(seconds * scale)))
    }
}

#[derive(Default, Clone, Copy)]
enum Exit {
    #[default]
    Success,
    Nonzero,
    Code(i32),
}

impl<'de> Deserialize<'de> for Exit {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match Value::deserialize(d)? {
            Value::Number(n) if n.as_i64() == Some(0) => Ok(Self::Success),
            Value::Number(n) => Ok(Self::Code(n.as_i64().unwrap() as i32)),
            Value::String(s) if s == "nonzero" => Ok(Self::Nonzero),
            other => Err(serde::de::Error::custom(format!(
                "exit must be a code or nonzero, got {other}"
            ))),
        }
    }
}

#[derive(Clone, Default)]
struct Outcome {
    code: Option<i32>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    elapsed: Duration,
}

impl Outcome {
    fn ok(stdout: impl Into<Vec<u8>>) -> Self {
        Self {
            code: Some(0),
            stdout: stdout.into(),
            ..Self::default()
        }
    }

    fn failed(error: impl std::fmt::Display) -> Self {
        Self {
            code: Some(1),
            stderr: error.to_string().into_bytes(),
            ..Self::default()
        }
    }

    fn stream(&self, name: &str) -> Option<Vec<u8>> {
        match name {
            "stdout" => Some(self.stdout.clone()),
            "stderr" => Some(self.stderr.clone()),
            "output" => Some([&self.stdout[..], &self.stderr[..]].concat()),
            _ => None,
        }
    }

    fn json(&self) -> Result<Value, String> {
        serde_json::from_slice(&self.stdout)
            .map_err(|e| format!("stdout is not one JSON value: {e}"))
    }

    fn describe(&self) -> String {
        let clip = |bytes: &[u8]| {
            let text = String::from_utf8_lossy(bytes);
            text.chars().take(6000).collect::<String>()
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
        command
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let began = Instant::now();
        let mut child = command
            .spawn()
            .map_err(|e| format!("spawn {command:?}: {e}"))?;
        if let Some(input) = stdin {
            child
                .stdin
                .take()
                .unwrap()
                .write_all(&input.0)
                .map_err(|e| e.to_string())?;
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

    fn finish(mut self) -> Outcome {
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            if self.began.elapsed() > PROCESS_DEADLINE {
                let _ = self.child.kill();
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
    vars: Vec<(&'static str, String)>,
    env: BTreeMap<String, String>,
    outputs: HashMap<String, Outcome>,
    spawned: HashMap<String, Proc>,
    held: HashMap<String, Held>,
    releases: Vec<JoinHandle<()>>,
}

impl Drop for Run {
    fn drop(&mut self) {
        for proc in self.spawned.values_mut() {
            let _ = proc.child.kill();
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
        let dir = |name: &str| root.join(name).display().to_string();
        let orbit = orbit_bin();
        let bin_dir = orbit.parent().unwrap().to_path_buf();
        let inherited_path = std::env::var("PATH").unwrap_or_default();
        let vars = vec![
            ("TMP", root.display().to_string()),
            ("REPO", dir("repo")),
            ("DATA", dir("data")),
            ("HOME", dir("home")),
            ("PID", std::process::id().to_string()),
            ("ORBIT", orbit.display().to_string()),
            ("PATH", format!("{}:{inherited_path}", bin_dir.display())),
        ];
        for name in ["repo", "data", "home"] {
            std::fs::create_dir_all(root.join(name)).unwrap();
        }
        std::fs::write(
            root.join("home/.gitconfig"),
            "[user]\n\tname = Test\n\temail = test@test.com\n[init]\n\tdefaultBranch = main\n",
        )
        .unwrap();
        let deps = bin_dir.join("deps").display().to_string();
        let mut env: BTreeMap<String, String> = [
            ("PATH", "$PATH"),
            ("HOME", "$HOME"),
            ("TMPDIR", "$TMP"),
            ("ORBIT_DATA_DIR", "$DATA"),
            ("ORBIT_TELEMETRY_DISABLED", "1"),
            ("XDG_CACHE_HOME", "$TMP/cache"),
            ("GIT_CEILING_DIRECTORIES", "$TMP"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("DYLD_LIBRARY_PATH", &deps),
            ("LD_LIBRARY_PATH", &deps),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        env.extend(case.env.clone());
        let mut run = Self {
            _tmp: tmp,
            vars,
            env: BTreeMap::new(),
            outputs: HashMap::new(),
            spawned: HashMap::new(),
            held: HashMap::new(),
            releases: Vec::new(),
        };
        run.env = env
            .into_iter()
            .map(|(k, v)| (k, run.expand_str(&v)))
            .collect();
        let repo = PathBuf::from(run.var("REPO"));
        for fixture in &case.fixtures {
            let spec: FileSpec = run.decode(fixture)?;
            write_file(&repo, &spec)?;
        }
        if case.git.is_some() {
            let init = "git init -q && git add -A && git commit -qm initial";
            let outcome = Proc::start(run.shell(init, &repo), None)?.finish();
            if outcome.code != Some(0) {
                return Err(format!("git init failed\n{}", outcome.describe()));
            }
        }
        Ok(run)
    }

    fn var(&self, name: &str) -> &str {
        &self.vars.iter().find(|(k, _)| *k == name).unwrap().1
    }

    fn steps(&mut self, case: &Case) -> Result<(), String> {
        for (index, raw) in case.steps.iter().enumerate() {
            let fail = |error: String| {
                let shown = serde_json::to_string(raw).unwrap_or_default();
                format!("step {index} {shown}\n{error}")
            };
            let step: Step = self.decode(raw).map_err(fail)?;
            let deadline = step.retry.as_ref().map(|d| Instant::now() + d.0);
            let outcome = loop {
                let outcome = self.execute(&step).map_err(fail)?;
                let Some(outcome) = outcome else { break None };
                match self.check(&step, &outcome) {
                    Ok(()) => break Some(outcome),
                    Err(_) if deadline.is_some_and(|d| Instant::now() < d) => {
                        if let Some(name) = &step.hold {
                            self.held.remove(name);
                        }
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    Err(error) => return Err(fail(format!("{error}\n{}", outcome.describe()))),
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
            Value::String(text) => Value::String(self.captures(&self.expand_str(text))?),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|v| self.expand(v))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| Ok((k.clone(), self.expand(v)?)))
                    .collect::<Result<_, String>>()?,
            ),
            other => other.clone(),
        })
    }

    fn expand_str(&self, text: &str) -> String {
        let mut out = text.to_string();
        for (name, value) in &self.vars {
            let token = format!("${name}");
            let mut from = 0;
            while let Some(at) = out[from..].find(&token).map(|i| i + from) {
                let end = at + token.len();
                let continues = out[end..]
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
                if continues {
                    from = end;
                    continue;
                }
                out.replace_range(at..end, value);
                from = at + value.len();
            }
        }
        out
    }

    fn captures(&self, text: &str) -> Result<String, String> {
        let mut out = String::new();
        let mut rest = text;
        while let Some(start) = rest.find("{{") {
            let end = rest[start..].find("}}").ok_or("unclosed {{")? + start;
            let (id, path) = rest[start + 2..end]
                .split_once(':')
                .unwrap_or((&rest[start + 2..end], ""));
            let outcome = self
                .outputs
                .get(id)
                .ok_or_else(|| format!("no output named {id}"))?;
            out.push_str(&rest[..start]);
            if path.is_empty() {
                out.push_str(String::from_utf8_lossy(&outcome.stdout).trim_end_matches('\n'));
            } else {
                match json_at(&outcome.json()?, path)? {
                    Value::String(s) => out.push_str(s),
                    other => out.push_str(&other.to_string()),
                }
            }
            rest = &rest[end + 2..];
        }
        out.push_str(rest);
        Ok(out)
    }

    fn shell(&self, script: &str, cwd: &Path) -> Command {
        let mut command = Command::new("sh");
        command.args(["-ec", script]);
        command.env_clear().envs(&self.env).current_dir(cwd);
        command
    }

    fn command(&self, step: &Step) -> Result<Option<Command>, String> {
        let cwd = PathBuf::from(
            step.cwd
                .clone()
                .unwrap_or_else(|| self.var("TMP").to_string()),
        );
        let mut command = match (&step.run, &step.sh) {
            (Some(args), None) => {
                let mut command = Command::new(orbit_bin());
                command
                    .args(args)
                    .env_clear()
                    .envs(&self.env)
                    .current_dir(&cwd);
                command
            }
            (None, Some(script)) => self.shell(script, &cwd),
            (None, None) => return Ok(None),
            _ => return Err("a step has either run or sh".into()),
        };
        command.envs(&step.env);
        Ok(Some(command))
    }

    fn execute(&mut self, step: &Step) -> Result<Option<Outcome>, String> {
        let began = Instant::now();
        let command = self.command(step)?;
        let mut outcome = if let Some(name) = &step.spawn {
            let command = command.ok_or("spawn needs run or sh")?;
            let proc = Proc::start(command, step.stdin.as_ref())?;
            self.spawned.insert(name.clone(), proc);
            return Ok(None);
        } else if let Some(command) = command {
            Proc::start(command, step.stdin.as_ref())?.finish()
        } else if let Some(name) = &step.wait {
            self.spawned
                .remove(name)
                .ok_or_else(|| format!("nothing spawned as {name}"))?
                .finish()
        } else if let Some(name) = &step.kill {
            let mut proc = self
                .spawned
                .remove(name)
                .ok_or_else(|| format!("nothing spawned as {name}"))?;
            match proc.child.kill() {
                Ok(()) => Outcome {
                    code: Some(0),
                    ..proc.finish()
                },
                Err(error) => Outcome::failed(error),
            }
        } else if let Some(files) = &step.modify {
            let repo = PathBuf::from(self.var("REPO"));
            for file in files {
                write_file(&repo, file)?;
            }
            Outcome::ok("")
        } else if let Some(paths) = &step.delete {
            let repo = PathBuf::from(self.var("REPO"));
            for path in paths {
                let path = path.path(&repo);
                let meta = std::fs::symlink_metadata(&path)
                    .map_err(|e| format!("{}: {e}", path.display()))?;
                if meta.is_dir() {
                    std::fs::remove_dir_all(&path)
                } else {
                    std::fs::remove_file(&path)
                }
                .map_err(|e| format!("{}: {e}", path.display()))?;
            }
            Outcome::ok("")
        } else if let Some(name) = &step.hold {
            self.hold(name, step)
        } else if let Some(name) = &step.release {
            let held = self
                .held
                .remove(name)
                .ok_or_else(|| format!("nothing held as {name}"))?;
            match (held, &step.after) {
                (Held::Listen(listener), _) => {
                    let accepted = std::iter::from_fn(|| listener.accept().ok()).count();
                    Outcome::ok(accepted.to_string())
                }
                (held, Some(delay)) => {
                    let delay = delay.0;
                    self.releases.push(std::thread::spawn(move || {
                        std::thread::sleep(delay);
                        drop(held);
                    }));
                    Outcome::ok("")
                }
                (held, None) => {
                    drop(held);
                    Outcome::ok("")
                }
            }
        } else if let Some(target) = &step.duckdb {
            match self.held.get(target) {
                Some(Held::Db(client)) => duckdb_step(client, step),
                Some(_) => return Err(format!("{target} is not a database")),
                None => match open_db(target, step.read_only) {
                    Ok(client) => duckdb_step(&client, step),
                    Err(error) => Outcome::failed(error),
                },
            }
        } else {
            return Err("step has no action".into());
        };
        if outcome.elapsed.is_zero() {
            outcome.elapsed = began.elapsed();
        }
        Ok(Some(outcome))
    }

    fn hold(&mut self, name: &str, step: &Step) -> Outcome {
        let held = if let Some(path) = &step.lock {
            let file = match std::fs::File::options().read(true).write(true).open(path) {
                Ok(file) => file,
                Err(error) => return Outcome::failed(format!("{path}: {error}")),
            };
            let locked = if step.shared {
                file.try_lock_shared()
            } else {
                file.try_lock()
            };
            match locked {
                Ok(()) => Held::Lock(file),
                Err(error) => return Outcome::failed(error),
            }
        } else if let Some(path) = &step.duckdb {
            match open_db(path, step.read_only) {
                Ok(client) => Held::Db(client),
                Err(error) => return Outcome::failed(error),
            }
        } else if step.listen == Some(true) {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            self.outputs.insert(name.to_string(), Outcome::ok(url));
            Held::Listen(listener)
        } else {
            return Outcome::failed("hold needs lock, duckdb, or listen");
        };
        self.held.insert(name.to_string(), held);
        Outcome::ok("")
    }

    fn check(&self, step: &Step, outcome: &Outcome) -> Result<(), String> {
        let exited = match step.exit {
            Exit::Success => outcome.code == Some(0),
            Exit::Nonzero => outcome.code != Some(0),
            Exit::Code(code) => outcome.code == Some(code),
        };
        if !exited {
            return Err("unexpected exit".into());
        }
        let base = PathBuf::from(self.var("REPO"));
        for assertion in &step.assert {
            let [(key, expected)] = assertion.iter().collect::<Vec<_>>()[..] else {
                return Err(format!("an assertion has one key: {assertion:?}"));
            };
            check_one(key, expected, outcome, &self.outputs, &base)
                .map_err(|error| format!("assert {key}: {error}"))?;
        }
        Ok(())
    }
}

fn check_one(
    key: &str,
    expected: &Value,
    outcome: &Outcome,
    outputs: &HashMap<String, Outcome>,
    base: &Path,
) -> Result<(), String> {
    let bytes = |value: &Value| -> Result<Vec<u8>, String> {
        serde_json::from_value::<Bytes>(value.clone())
            .map(|b| b.0)
            .map_err(|e| e.to_string())
    };
    let paths = |value: &Value| -> Result<Vec<PathBuf>, String> {
        let list: Vec<Bytes> = serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
        Ok(list.iter().map(|p| p.path(base)).collect())
    };
    let duration = |value: &Value| -> Result<Duration, String> {
        serde_json::from_value::<Dur>(value.clone())
            .map(|d| d.0)
            .map_err(|e| e.to_string())
    };
    let expect = |holds: bool, what: String| if holds { Ok(()) } else { Err(what) };
    match key {
        "same_as" => {
            let id = expected.as_str().ok_or("same_as takes a step id")?;
            let other = outputs
                .get(id)
                .ok_or_else(|| format!("no output named {id}"))?;
            expect(
                other.stdout == outcome.stdout,
                format!("stdout differs from {id}:\n{}", other.describe()),
            )
        }
        "row_count" => {
            let rows = outcome.json()?;
            let count = rows.as_array().ok_or("stdout is not a JSON array")?.len();
            expect(
                Some(count as u64) == expected.as_u64(),
                format!("{count} rows"),
            )
        }
        "row" => {
            let rows = outcome.json()?;
            let found = rows
                .as_array()
                .ok_or("stdout is not a JSON array")?
                .iter()
                .any(|row| subset(expected, row));
            expect(found, format!("no row matches {expected}"))
        }
        "json" => {
            let spec = expected.as_object().ok_or("json takes {path, <op>}")?;
            let path = spec.get("path").and_then(Value::as_str).unwrap_or("");
            let value = outcome.json()?;
            let actual = json_at(&value, path)?;
            for (op, want) in spec.iter().filter(|(k, _)| *k != "path") {
                let holds = match op.as_str() {
                    "eq" => actual == want,
                    "contains" => match (actual, want) {
                        (Value::String(text), Value::String(part)) => text.contains(part.as_str()),
                        (Value::Array(items), want) => items.contains(want),
                        _ => false,
                    },
                    "ge" => actual
                        .as_f64()
                        .zip(want.as_f64())
                        .is_some_and(|(a, w)| a >= w),
                    "is" => json_type(actual) == want.as_str().unwrap_or_default(),
                    other => return Err(format!("unknown json op {other}")),
                };
                expect(holds, format!("{path} = {actual}; want {op} {want}"))?;
            }
            Ok(())
        }
        "files_exist" => paths(expected)?.iter().try_for_each(|p| {
            expect(
                std::fs::symlink_metadata(p).is_ok(),
                format!("{} is missing", p.display()),
            )
        }),
        "files_absent" => paths(expected)?.iter().try_for_each(|p| {
            expect(
                std::fs::symlink_metadata(p).is_err(),
                format!("{} exists", p.display()),
            )
        }),
        "took_at_least" => {
            let at_least = duration(expected)?;
            expect(
                outcome.elapsed >= at_least,
                format!("took {:?}", outcome.elapsed),
            )
        }
        "took_under" => {
            let under = duration(expected)?;
            expect(
                outcome.elapsed < under,
                format!("took {:?}", outcome.elapsed),
            )
        }
        _ => {
            let (stream, op) = key.split_once('_').ok_or("unknown assertion")?;
            let text = outcome.stream(stream).ok_or("unknown assertion")?;
            let find = |part: &[u8]| part.is_empty() || text.windows(part.len()).any(|w| w == part);
            let regex = |pattern: &Value| {
                regex::bytes::Regex::new(pattern.as_str().unwrap_or_default())
                    .map_err(|e| e.to_string())
            };
            let shown = || format!("{expected}");
            match op {
                "contains" => expect(find(&bytes(expected)?), format!("missing {}", shown())),
                "not_contains" => expect(!find(&bytes(expected)?), format!("found {}", shown())),
                "eq" => expect(
                    text == bytes(expected)?,
                    format!("not equal to {}", shown()),
                ),
                "starts_with" => expect(
                    text.starts_with(&bytes(expected)?),
                    format!("does not start with {}", shown()),
                ),
                "ends_with" => expect(
                    text.ends_with(&bytes(expected)?),
                    format!("does not end with {}", shown()),
                ),
                "matches" => expect(
                    regex(expected)?.is_match(&text),
                    format!("does not match {}", shown()),
                ),
                "not_matches" => expect(
                    !regex(expected)?.is_match(&text),
                    format!("matches {}", shown()),
                ),
                "lines" => {
                    let lines = String::from_utf8_lossy(&text).lines().count();
                    expect(
                        Some(lines as u64) == expected.as_u64(),
                        format!("{lines} lines"),
                    )
                }
                "count" => {
                    let part = bytes(expected.get("text").ok_or("count takes {text, n}")?)?;
                    let n = text
                        .windows(part.len().max(1))
                        .filter(|w| *w == &part[..])
                        .count();
                    expect(
                        Some(n as u64) == expected["n"].as_u64(),
                        format!("{n} occurrences"),
                    )
                }
                _ => Err("unknown assertion".into()),
            }
        }
    }
}

fn subset(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Object(want), Value::Object(have)) => want
            .iter()
            .all(|(k, v)| have.get(k).is_some_and(|a| subset(v, a))),
        _ => expected == actual,
    }
}

fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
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

fn write_file(base: &Path, spec: &FileSpec) -> Result<(), String> {
    let path = spec.path.path(base);
    std::fs::create_dir_all(path.parent().unwrap()).map_err(|e| e.to_string())?;
    std::fs::write(&path, &spec.content.0).map_err(|e| format!("{}: {e}", path.display()))?;
    if let Some(offset) = &spec.mtime {
        let file = std::fs::File::options()
            .write(true)
            .open(&path)
            .map_err(|e| e.to_string())?;
        file.set_modified(SystemTime::now() + offset.0)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn open_db(path: &str, read_only: bool) -> Result<duckdb_client::DuckDbClient, String> {
    let path = Path::new(path);
    let mode = if read_only {
        duckdb_client::OpenMode::ReadOnly(path)
    } else {
        duckdb_client::OpenMode::ReadWrite(path)
    };
    duckdb_client::DuckDbClient::open(mode).map_err(|e| e.to_string())
}

fn duckdb_step(client: &duckdb_client::DuckDbClient, step: &Step) -> Outcome {
    if let Some(sql) = &step.sql
        && let Err(error) = client.initialize_schema(sql)
    {
        return Outcome::failed(error);
    }
    let Some(query) = &step.query else {
        return Outcome::ok("");
    };
    match client.query_arrow(query) {
        Ok(batches) => {
            let mut out = String::new();
            for batch in &batches {
                for row in 0..batch.num_rows() {
                    let cells: Vec<String> = batch
                        .columns()
                        .iter()
                        .map(|column| {
                            arrow::util::display::array_value_to_string(column, row).unwrap()
                        })
                        .collect();
                    out.push_str(&cells.join("\t"));
                    out.push('\n');
                }
            }
            Outcome::ok(out)
        }
        Err(error) => Outcome::failed(error),
    }
}
