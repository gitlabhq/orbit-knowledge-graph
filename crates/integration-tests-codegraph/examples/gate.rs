//! Runs every incremental fixture suite in one process and compares the
//! failures with a saved list.
//!
//! `cargo run -q -p integration-tests-codegraph --profile gate --no-default-features --example gate -- [--save FILE] [--base FILE] [NAME...] 2>LOG`
//!
//! With `CGI_RULES_DIR` set to the crate dir of code-graph-incremental, rules
//! and fixtures are read from disk under it, so a YAML change needs no
//! rebuild and one binary serves every worktree with the same Rust. A suite
//! spending more than `CGI_SUITE_SECS` (10 by default) of CPU time on its
//! thread counts as a timeout; one still running after six times that in
//! wall time counts as hung.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;

#[cfg(feature = "profile")]
use code_graph_incremental::engine::profile;

enum Outcome {
    Pass,
    Fail,
    Timeout,
    Hung,
}

struct Done {
    name: String,
    outcome: Outcome,
    cpu: f64,
    wall: f64,
}

fn main() {
    let mut args = std::env::args().skip(1);
    let (mut save, mut base, mut names) = (None, None, Vec::new());
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--save" => save = args.next(),
            "--base" => base = args.next(),
            _ => names.push(arg),
        }
    }
    let limit = Duration::from_secs(
        std::env::var("CGI_SUITE_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10),
    );
    let root = match std::env::var_os("CGI_RULES_DIR") {
        Some(rules) => {
            Path::new(&rules).join("../integration-tests-codegraph/fixtures_incremental")
        }
        None => Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures_incremental"),
    };
    let mut suites = Vec::new();
    find(&root, &root, &mut suites);
    suites.sort();
    if !names.is_empty() {
        suites.retain(|(name, _)| names.iter().any(|n| n == name));
    }
    std::panic::set_hook(Box::new(|info| eprintln!("{info}")));
    let started = Instant::now();
    let workers = std::thread::available_parallelism().map_or(4, usize::from);
    let queue = Arc::new(Mutex::new(suites.clone()));
    let running: Arc<Mutex<BTreeMap<String, Instant>>> = Arc::default();
    let backstop = limit * 6;
    let (done, results) = mpsc::channel::<Done>();
    let worker = {
        let (queue, running, done) = (queue.clone(), running.clone(), done.clone());
        move || {
            let (queue, running, done) = (queue.clone(), running.clone(), done.clone());
            std::thread::spawn(move || work(&queue, &running, &done, limit));
        }
    };
    for _ in 0..workers {
        worker();
    }
    drop(done);
    let mut outcomes: BTreeMap<String, Done> = BTreeMap::new();
    while outcomes.len() < suites.len() {
        match results.recv_timeout(Duration::from_millis(100)) {
            Ok(done) => {
                outcomes.entry(done.name.clone()).or_insert(done);
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        let hung: Vec<(String, f64)> = running
            .lock()
            .expect("running")
            .iter()
            .filter(|(name, at)| at.elapsed() > backstop && !outcomes.contains_key(*name))
            .map(|(name, at)| (name.clone(), at.elapsed().as_secs_f64()))
            .collect();
        for (name, wall) in hung {
            let done = Done {
                name: name.clone(),
                outcome: Outcome::Hung,
                cpu: f64::NAN,
                wall,
            };
            outcomes.insert(name, done);
            worker();
        }
    }
    let elapsed = started.elapsed();
    let pick = |want: fn(&Outcome) -> bool| -> BTreeSet<String> {
        outcomes
            .iter()
            .filter(|(_, done)| want(&done.outcome))
            .map(|(n, _)| n.clone())
            .collect()
    };
    let failed = pick(|o| !matches!(o, Outcome::Pass));
    let timeouts = pick(|o| matches!(o, Outcome::Timeout));
    let hung = pick(|o| matches!(o, Outcome::Hung));
    println!(
        "{} suites: {} passing, {} failing ({} over {}s CPU, {} hung past {}s wall) in {:.1}s",
        suites.len(),
        suites.len() - failed.len(),
        failed.len(),
        timeouts.len(),
        limit.as_secs(),
        hung.len(),
        backstop.as_secs(),
        elapsed.as_secs_f64()
    );
    let mut slow: Vec<&Done> = outcomes.values().filter(|d| d.wall >= 1.0).collect();
    slow.sort_by(|a, b| b.cpu.total_cmp(&a.cpu));
    println!("       cpu      wall");
    for done in slow.iter().take(25) {
        let mark = match done.outcome {
            Outcome::Pass => "pass",
            Outcome::Fail => "FAIL",
            Outcome::Timeout => "TIMEOUT",
            Outcome::Hung => "HUNG",
        };
        println!(
            "  {:7.2}s {:7.2}s {mark:7} {}",
            done.cpu, done.wall, done.name
        );
    }
    if let Some(base) = base {
        let before: BTreeSet<String> = std::fs::read_to_string(&base)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .filter(|name| outcomes.contains_key(name))
            .collect();
        let new: Vec<&String> = failed.difference(&before).collect();
        let fixed: Vec<&String> = before.difference(&failed).collect();
        println!("newly failing ({}): {}", new.len(), join(&new));
        println!("newly passing ({}): {}", fixed.len(), join(&fixed));
    }
    if let Some(save) = save {
        let list: Vec<&str> = failed.iter().map(String::as_str).collect();
        std::fs::write(&save, list.join("\n") + "\n").expect("save failures");
    }
    #[cfg(feature = "profile")]
    if *profile::ON {
        eprintln!("{}", profile::report());
        match profile::save() {
            Ok(Some(path)) => println!("profile: {}", path.display()),
            Ok(None) => {}
            Err(error) => println!("profile not written: {error}"),
        }
    }
    std::process::exit(0);
}

type Queue = Arc<Mutex<Vec<(String, PathBuf)>>>;
type Running = Arc<Mutex<BTreeMap<String, Instant>>>;

/// Runs queued suites one at a time on a one-thread pool, so a suite never
/// runs another suite's work while it waits on its own.
fn work(queue: &Queue, running: &Running, done: &mpsc::Sender<Done>, limit: Duration) {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .stack_size(code_graph_incremental::driver::WORKER_STACK_BYTES)
        .build()
        .expect("suite pool");
    loop {
        let Some((name, path)) = queue.lock().expect("queue").pop() else {
            return;
        };
        let yaml = std::fs::read_to_string(&path).expect("fixture");
        let at = Instant::now();
        running.lock().expect("running").insert(name.clone(), at);
        eprintln!("start {name}");
        let (run, cpu) = pool.install(|| {
            let cpu = ThreadTime::now();
            let run = std::panic::catch_unwind(AssertUnwindSafe(|| {
                integration_tests_codegraph::check_incremental_suite(&yaml, limit)
            }));
            (run, cpu.elapsed().as_secs_f64())
        });
        running.lock().expect("running").remove(&name);
        eprintln!("end {name}");
        let outcome = match run {
            Ok(Ok(())) => Outcome::Pass,
            Ok(Err(code_graph_incremental::Error::Killed(_))) => Outcome::Timeout,
            Ok(Err(_)) => Outcome::Fail,
            Err(_) => Outcome::Fail,
        };
        let _ = done.send(Done {
            name,
            outcome,
            cpu,
            wall: at.elapsed().as_secs_f64(),
        });
    }
}

fn join(names: &[&String]) -> String {
    names
        .iter()
        .map(|n| n.as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Every suite file under `dir`, named as the test harness names it.
fn find(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    for entry in std::fs::read_dir(dir).expect("fixture dir").flatten() {
        let path = entry.path();
        if path.is_dir() {
            find(root, &path, out);
        } else if path.extension().is_some_and(|e| e == "yaml") {
            let rel = path
                .strip_prefix(root)
                .expect("under root")
                .to_string_lossy();
            let name = rel
                .replace(['/', '.', '-'], "_")
                .trim_end_matches("_yaml")
                .to_string();
            out.push((name, path));
        }
    }
}
