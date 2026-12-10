use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use cgi_next::builtins::host_builtins;
use cgi_next::frontend::{
    build_project_tree, collect_repo_files, collect_yaml, languages, parse_ts, route_ext,
};
use cgi_next::sinks::{FileSink, TsvEventSink, VecSink, rss_mb};
use rayon::prelude::*;
use tree_vm_next::ir::{Event, EventSink, NoopSink, OutputSink};
use tree_vm_next::load::load_plan;
use tree_vm_next::run::run_pipeline;
use tree_vm_next::std::builtins;
use tree_vm_next::store::{Config, State};
use tree_vm_next::tree::Tree;
use tree_vm_next::val::intern;

struct LiveSink<'a>(&'a dyn EventSink);

impl EventSink for LiveSink<'_> {
    fn on(&self, event: Event<'_>) {
        if let Event::PhaseEnd {
            phase,
            mode,
            items,
            laps,
            edges,
            memos,
            hits,
            misses,
            cycles,
            ns,
        } = &event
        {
            let _ = writeln!(
                std::io::stderr(),
                "  [{phase:12}] {mode:8} items={items:5} laps={laps} edges={edges:7} memos={memos:8} hits={hits:8} misses={misses:8} cyc={cycles:5} rss={:5}MB ({:.1}ms)",
                rss_mb(),
                *ns as f64 / 1e6
            );
        }
        self.0.on(event);
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (mut repo, mut out_dir, mut obs_dir) = (None, None, None);
    let mut config_root = PathBuf::from("crates/code-graph-incremental");
    let (mut check_ref, mut edit_bench, mut drop_phase_memos) = (false, false, false);
    let (mut timeout_sec, mut max_rss_gb, mut item_budget_ms) = (300u64, 25u64, 0u64);
    let (mut max_memos, mut max_item_edges) = (0usize, 0usize);

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--rules" => {
                i += 1;
                config_root = PathBuf::from(&args[i]);
            }
            "--out" => {
                i += 1;
                out_dir = Some(PathBuf::from(&args[i]));
            }
            "--observe" => {
                i += 1;
                obs_dir = Some(PathBuf::from(&args[i]));
            }
            "--timeout-sec" => {
                i += 1;
                timeout_sec = args[i].parse()?;
            }
            "--max-rss-gb" => {
                i += 1;
                max_rss_gb = args[i].parse()?;
            }
            "--max-memos" => {
                i += 1;
                max_memos = args[i].parse()?;
            }
            "--item-budget-ms" => {
                i += 1;
                item_budget_ms = args[i].parse()?;
            }
            "--max-item-edges" => {
                i += 1;
                max_item_edges = args[i].parse()?;
            }
            "--drop-phase-memos" => drop_phase_memos = true,
            "--check-reference" => check_ref = true,
            "--edit-bench" => edit_bench = true,
            arg if repo.is_none() => repo = Some(PathBuf::from(arg)),
            other => return Err(format!("unknown arg: {other}").into()),
        }
        i += 1;
    }
    let repo = repo.ok_or("usage: cgi-next <REPO_DIR> [--rules DIR] [--out DIR] [--observe DIR] [--timeout-sec N] [--max-rss-gb N] [--max-memos N] [--item-budget-ms N] [--max-item-edges N] [--drop-phase-memos] [--check-reference] [--edit-bench]")?;

    let abort = Arc::new(AtomicBool::new(false));
    {
        let (abort, started) = (abort.clone(), Instant::now());
        let (soft_mb, hard_mb) = (max_rss_gb * 1024, (max_rss_gb + 1) * 1024);
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(Duration::from_secs(1));
                let rss = rss_mb();
                if rss >= hard_mb {
                    let _ = writeln!(
                        std::io::stderr(),
                        "WATCHDOG HARD-KILL: RSS {rss}MB >= {hard_mb}MB"
                    );
                    std::process::exit(137);
                }
                if rss >= soft_mb || (timeout_sec > 0 && started.elapsed().as_secs() >= timeout_sec)
                {
                    let _ = writeln!(
                        std::io::stderr(),
                        "WATCHDOG ABORT: rss={rss}MB elapsed={}s",
                        started.elapsed().as_secs()
                    );
                    abort.store(true, Ordering::Relaxed);
                    return;
                }
            }
        });
    }

    let t0 = Instant::now();
    let pipeline_yaml = std::fs::read_to_string(config_root.join("config/pipeline.yaml"))?;
    let mut modules = Vec::new();
    for sub in ["config/rules", "config/lib", "langs"] {
        collect_yaml(&config_root.join(sub), &mut modules);
    }

    let langs = languages();
    let scopes: Vec<(String, Vec<String>)> = langs
        .iter()
        .map(|l| {
            let sees = if matches!(l.scope, "typescript" | "tsx" | "jsx" | "javascript") {
                ["typescript", "tsx", "jsx", "javascript"]
                    .map(str::to_owned)
                    .to_vec()
            } else {
                vec![]
            };
            (l.scope.to_owned(), sees)
        })
        .collect();
    let mut natives = builtins();
    natives.extend(host_builtins());
    let plan = load_plan(&pipeline_yaml, &modules, &natives, &scopes)?;
    let _ = writeln!(
        std::io::stderr(),
        "loaded plan: {} modules, {} phases ({} exclusive, {} shared) in {:.1}ms",
        modules.len(),
        plan.phases.len(),
        plan.phases.iter().filter(|p| p.exclusive).count(),
        plan.phases.iter().filter(|p| !p.exclusive).count(),
        t0.elapsed().as_secs_f64() * 1e3,
    );

    let parse_t0 = Instant::now();
    let mut files = Vec::new();
    collect_repo_files(&repo, &repo, &langs, &mut files);
    let parsed: Vec<(String, u32, Tree, Arc<[u8]>)> = files
        .par_iter()
        .filter_map(|(rel, full)| {
            if abort.load(Ordering::Relaxed) {
                return None;
            }
            let lang = route_ext(rel, &langs)?;
            let bytes: Arc<[u8]> = std::fs::read(full).ok()?.into();
            let tree = parse_ts(lang, rel, bytes.clone())?;
            let scope = plan.scope_names.iter().position(|s| s == lang.scope)? as u32;
            Some((rel.clone(), scope, tree, bytes))
        })
        .collect();
    let total_nodes: usize = parsed.iter().map(|(_, _, t, _)| t.nodes.len()).sum();
    let _ = writeln!(
        std::io::stderr(),
        "parsed {} files ({total_nodes} raw AST nodes) in {:.1}ms | rss={}MB",
        parsed.len(),
        parse_t0.elapsed().as_secs_f64() * 1e3,
        rss_mb(),
    );

    let files_set = plan
        .sets
        .get("per_input")
        .copied()
        .unwrap_or_else(|| intern("files"));
    let project_set = plan
        .sets
        .get("whole")
        .copied()
        .unwrap_or_else(|| intern("project"));
    let mount = |_host: u32, _g: &str, _n: &str, _txt: &str| None;
    let observe_evals = obs_dir.is_some();
    let first_file = parsed.first().map(|(n, _, _, b)| (n.clone(), b.clone()));
    let names: Vec<String> = parsed.iter().map(|(n, _, _, _)| n.clone()).collect();
    let make_cfg = |reference: bool| Config {
        reference,
        observe: observe_evals,
        drop_memos: drop_phase_memos,
        max_memos,
        budget_ms: item_budget_ms,
        max_edges: max_item_edges,
        abort: Some(abort.clone()),
    };
    let mut ref_parsed = if check_ref {
        parsed.clone()
    } else {
        Vec::new()
    };
    let mut state = State {
        bits: plan.bits.clone(),
        cfg: make_cfg(false),
        ..Default::default()
    };
    for (_, scope, tree, _) in parsed {
        state.add_tree(tree, files_set, scope);
    }
    state.add_tree(build_project_tree(&names), project_set, 0);

    let obs = obs_dir.as_deref().map(TsvEventSink::new).transpose()?;
    let base_sink: &dyn EventSink = obs.as_ref().map_or(&NoopSink as &dyn EventSink, |s| s);
    let event_sink = LiveSink(base_sink);
    let vec_out = VecSink::default();
    let file_out = out_dir
        .as_ref()
        .map(|d| {
            std::fs::create_dir_all(d)?;
            FileSink::create(&d.join("output.tsv"))
        })
        .transpose()?;
    let out_sink: &dyn OutputSink = file_out.as_ref().map_or(&vec_out as &dyn OutputSink, |f| f);

    let run_t0 = Instant::now();
    run_pipeline(&plan, &mut state, &mount, out_sink, &event_sink);
    let cold_ms = run_t0.elapsed().as_secs_f64() * 1e3;
    if let Some(f) = &file_out {
        f.flush()?;
    }
    if let Some(o) = &obs {
        o.flush()?;
    }

    let compacted_nodes: usize = state.items.iter().map(|i| i.tree.nodes.len()).sum();
    let mut shapes: BTreeMap<String, usize> = BTreeMap::new();
    let mut count_line = |line: &str| {
        if let Some(sh) = line
            .split('\t')
            .next()
            .and_then(|s| s.strip_prefix("shape="))
        {
            *shapes.entry(sh.to_owned()).or_default() += 1;
        }
    };
    let (out_len, out_bytes) = match &out_dir {
        Some(d) => {
            use std::io::BufRead;
            let path = d.join("output.tsv");
            let len = std::fs::metadata(&path)?.len() as usize;
            let rdr = std::io::BufReader::new(std::fs::File::open(&path)?);
            for line in rdr.lines() {
                count_line(&line?);
            }
            let bytes = if check_ref {
                std::fs::read(&path)?
            } else {
                Vec::new()
            };
            (len, bytes)
        }
        None => {
            let bytes = vec_out.0.lock().expect("out").clone();
            for line in std::str::from_utf8(&bytes)?.lines() {
                count_line(line);
            }
            (bytes.len(), bytes)
        }
    };
    let mem = state.bytes();
    let total_bytes: usize = mem.iter().map(|(_, b)| *b).sum();
    let mb = |b: usize| b as f64 / (1024.0 * 1024.0);
    let breakdown: Vec<String> = mem
        .iter()
        .map(|(k, b)| format!("{k}={:.1}MB", mb(*b)))
        .collect();
    let _ = writeln!(
        std::io::stderr(),
        "MEMORY (attributed={:.1}MB | os_rss={}MB): {}",
        mb(total_bytes),
        rss_mb(),
        breakdown.join(" ")
    );
    let _ = writeln!(
        std::io::stderr(),
        "COLD RUN: {cold_ms:.1}ms | nodes {total_nodes} -> {compacted_nodes} | edges: {} | memos: {} | output: {out_len} bytes ({} rows)",
        state.rel.edge_count(),
        state.crag.len(),
        shapes.values().sum::<usize>(),
    );
    for (k, v) in &shapes {
        let _ = writeln!(std::io::stderr(), "  shape={k}: {v}");
    }

    if check_ref {
        let mut ref_state = State {
            bits: plan.bits.clone(),
            cfg: make_cfg(true),
            ..Default::default()
        };
        for (_, scope, tree, _) in ref_parsed.drain(..) {
            ref_state.add_tree(tree, files_set, scope);
        }
        ref_state.add_tree(build_project_tree(&names), project_set, 0);
        let (ref_out, ref_t0) = (VecSink::default(), Instant::now());
        run_pipeline(&plan, &mut ref_state, &mount, &ref_out, &NoopSink);
        let ref_ms = ref_t0.elapsed().as_secs_f64() * 1e3;
        let ref_bytes = ref_out.0.lock().expect("ref").clone();
        if ref_bytes == out_bytes {
            let _ = writeln!(
                std::io::stderr(),
                "REFERENCE CHECK: PASS (byte-for-byte identical, ref {ref_ms:.1}ms vs cached {cold_ms:.1}ms)"
            );
        } else {
            let _ = writeln!(
                std::io::stderr(),
                "REFERENCE CHECK: DIFF (cached={} bytes, ref={} bytes)",
                out_bytes.len(),
                ref_bytes.len()
            );
        }
    }

    if edit_bench && let Some((name, bytes)) = first_file {
        let lang = route_ext(&name, &langs).expect("lang");
        let mut edited = bytes.to_vec();
        edited.extend_from_slice(b"\n// incremental edit\n");
        let new_tree = parse_ts(lang, &name, edited.into()).expect("reparse");
        let (inc_t0, inc_out) = (Instant::now(), VecSink::default());
        state.replace_tree(0, new_tree);
        run_pipeline(&plan, &mut state, &mount, &inc_out, &event_sink);
        let inc_ms = inc_t0.elapsed().as_secs_f64() * 1e3;
        if let Some(o) = &obs {
            o.flush()?;
        }
        let _ = writeln!(
            std::io::stderr(),
            "INCREMENTAL 1-FILE EDIT ({name}): {inc_ms:.2}ms ({:.1}x faster than cold {cold_ms:.1}ms)",
            cold_ms / inc_ms.max(0.01),
        );
    }

    Ok(())
}
