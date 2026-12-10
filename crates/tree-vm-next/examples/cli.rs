use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::FxHashMap;

use tree_vm_next::load::load_plan;
use tree_vm_next::std::builtins;
use tree_vm_next::term::{Call, Env};
use tree_vm_next::tree::{NAMED_FLAG, NONE, NodeSpec, SYNTH, Tree};
use tree_vm_next::val::{Loc, TRUE, Val, Vals, intern};
use tree_vm_next::vm::{
    Cx, Event, EventSink, FileSink, Native, NoopSink, OutputSink, State, TsvEventSink, VecSink,
    rss_mb, run_pipeline,
};

struct LangSpec {
    scope: &'static str,
    exts: &'static [&'static str],
    ts: fn() -> tree_sitter::Language,
}

fn languages() -> Vec<LangSpec> {
    vec![
        LangSpec {
            scope: "rust",
            exts: &["rs"],
            ts: || tree_sitter_rust::LANGUAGE.into(),
        },
        LangSpec {
            scope: "python",
            exts: &["py", "pyi"],
            ts: || tree_sitter_python::LANGUAGE.into(),
        },
        LangSpec {
            scope: "typescript",
            exts: &["ts", "mts", "cts"],
            ts: || tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
        },
        LangSpec {
            scope: "tsx",
            exts: &["tsx"],
            ts: || tree_sitter_typescript::LANGUAGE_TSX.into(),
        },
        LangSpec {
            scope: "jsx",
            exts: &["jsx"],
            ts: || tree_sitter_typescript::LANGUAGE_TSX.into(),
        },
        LangSpec {
            scope: "javascript",
            exts: &["js", "mjs", "cjs"],
            ts: || tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
        },
        LangSpec {
            scope: "go",
            exts: &["go"],
            ts: || tree_sitter_go::LANGUAGE.into(),
        },
        LangSpec {
            scope: "java",
            exts: &["java"],
            ts: || tree_sitter_java::LANGUAGE.into(),
        },
        LangSpec {
            scope: "ruby",
            exts: &["rb"],
            ts: || tree_sitter_ruby::LANGUAGE.into(),
        },
    ]
}

fn route_ext<'a>(path: &str, langs: &'a [LangSpec]) -> Option<&'a LangSpec> {
    let ext = Path::new(path).extension()?.to_str()?;
    langs.iter().find(|l| l.exts.contains(&ext))
}

fn parse_ts(lang: &LangSpec, rel_path: &str, bytes: Arc<[u8]>) -> Option<Tree> {
    let source = std::str::from_utf8(&bytes).ok()?;
    let ts_lang = (lang.ts)();
    let mut parser = tree_sitter::Parser::new();
    parser.set_language(&ts_lang).ok()?;
    let ts_tree = parser.parse(source, None)?;
    let kinds: Vec<u32> = (0..ts_lang.node_kind_count() as u16)
        .map(|id| ts_lang.node_kind_for_id(id).map_or(0, intern))
        .collect();
    let fields: Vec<u32> = std::iter::once(0)
        .chain(
            (1..=ts_lang.field_count() as u16)
                .map(|id| ts_lang.field_name_for_id(id).map_or(0, intern)),
        )
        .collect();

    let ts_root = ts_tree.root_node();
    let root_kind = if ts_root.is_error() {
        intern("__source_file")
    } else {
        kinds.get(ts_root.kind_id() as usize).copied().unwrap_or(0)
    };
    let mut tree = Tree::new(
        ts_root.descendant_count(),
        NodeSpec {
            kind: root_kind,
            field: 0,
            sym: intern(rel_path),
            start: ts_root.start_byte() as u32,
            end: ts_root.end_byte() as u32,
            flags: ts_root.is_named() as u32,
        },
        rel_path,
    );
    tree.grammar = lang.scope.to_owned();
    tree.lines = memchr::memchr_iter(b'\n', source.as_bytes())
        .map(|i| i as u32 + 1)
        .collect();
    tree.source = bytes;

    let mut cursor = ts_root.walk();
    let mut stack: Vec<(Option<u32>, usize)> = vec![(Some(tree.root), 1)];
    if cursor.goto_first_child() {
        loop {
            let n = cursor.node();
            let (parent, depth) = *stack.last().expect("parent");
            let id = parent.map(|p| {
                let kind = kinds.get(n.kind_id() as usize).copied().unwrap_or(0);
                let field = cursor
                    .field_id()
                    .map_or(0, |f| fields.get(f.get() as usize).copied().unwrap_or(0));
                tree.add(
                    p,
                    NodeSpec {
                        kind,
                        field,
                        sym: 0,
                        start: n.start_byte() as u32,
                        end: n.end_byte() as u32,
                        flags: n.is_named() as u32,
                    },
                )
            });
            if cursor.goto_first_child() {
                let next_d = depth + 1;
                stack.push((id.filter(|_| next_d <= 128), next_d));
                continue;
            }
            while !cursor.goto_next_sibling() {
                if !cursor.goto_parent() {
                    return Some(tree);
                }
                stack.pop();
            }
        }
    }
    Some(tree)
}

fn build_project_tree(paths: &[String]) -> Tree {
    let mut tree = Tree::new(
        paths.len() * 2 + 1,
        NodeSpec {
            kind: intern("__root"),
            sym: intern("."),
            flags: NAMED_FLAG | SYNTH,
            ..Default::default()
        },
        "project",
    );
    let mut dirs: FxHashMap<String, u32> = FxHashMap::default();
    dirs.insert(String::new(), tree.root);
    let (dir_k, file_k) = (intern("__dir"), intern("__file"));
    for p in paths {
        let parts: Vec<&str> = p.split('/').collect();
        let mut cur = tree.root;
        let mut acc = String::new();
        for &seg in &parts[..parts.len().saturating_sub(1)] {
            if !acc.is_empty() {
                acc.push('/');
            }
            acc.push_str(seg);
            cur = *dirs.entry(acc.clone()).or_insert_with(|| {
                tree.add(
                    cur,
                    NodeSpec {
                        kind: dir_k,
                        sym: intern(seg),
                        flags: NAMED_FLAG | SYNTH,
                        ..Default::default()
                    },
                )
            });
        }
        if let Some(&file_name) = parts.last() {
            tree.add(
                cur,
                NodeSpec {
                    kind: file_k,
                    sym: intern(file_name),
                    flags: NAMED_FLAG | SYNTH,
                    ..Default::default()
                },
            );
        }
    }
    tree
}

fn host_builtins() -> Vec<(&'static str, Native)> {
    vec![
        ("instances", |cx, c, env| {
            cx.arg(c, 0, env)
                .into_iter()
                .filter(|v| matches!(v, Val::Type(_)))
                .collect()
        }),
        ("instance", |cx, c, env| {
            cx.arg(c, 0, env)
                .into_iter()
                .filter_map(|v| v.loc())
                .map(Val::Type)
                .collect()
        }),
        ("nodes", |cx, c, env| {
            cx.arg(c, 0, env)
                .into_iter()
                .filter_map(|v| v.loc())
                .map(Val::Node)
                .collect()
        }),
        ("aligned", aligned),
        ("map_prefix", |cx, c, env| {
            edit_text(cx, c, env, 2, map_prefix)
        }),
        ("prefix_patterns", prefix_patterns),
        ("keep_last", |cx, c, env| {
            edit_text(cx, c, env, 3, keep_last)
        }),
        ("stem", |cx, c, env| edit_text(cx, c, env, 0, stem)),
        ("grammar", grammar),
        ("collapse_index", collapse_index_fn),
        ("build", ssa_build),
    ]
}

fn edit_text(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &Env,
    n: usize,
    f: for<'s> fn(&'s str, &[String]) -> Cow<'s, str>,
) -> Vals {
    let input = cx.arg(c, 0, env);
    let opts: Vec<String> = (1..=n).map(|i| cx.sym(c, i, env).to_owned()).collect();
    let mut out = Vals::new();
    for v in input {
        if v == Val::Stop {
            continue;
        }
        let s = cx.text(v);
        let r = f(&s, &opts);
        if !r.is_empty() {
            out.push(Val::Sym(intern(&r)));
        }
    }
    out
}

fn aligned(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let counterparts: Vec<Loc> = cx.arg(c, 0, env).iter().filter_map(|v| v.loc()).collect();
    let mut out = Vals::new();
    for at in cx.arg(c, 1, env).iter().filter_map(|v| v.loc()) {
        let t = cx.tree(at.tree);
        let p = t.nodes[at.node as usize].parent;
        if p == NONE {
            continue;
        }
        let kind = t.nodes[at.node as usize].spec.kind;
        let ord = t
            .kids(p)
            .filter(|&k| t.nodes[k as usize].spec.kind == kind)
            .position(|k| k == at.node);
        if let Some(l) = ord.and_then(|n| counterparts.get(n)).copied() {
            let v = Val::Node(l);
            if !out.contains(&v) {
                out.push(v);
            }
        }
    }
    out
}

fn prefix_patterns(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let Some(v) = cx.arg(c, 0, env).first().copied() else {
        return Vals::new();
    };
    let path = cx.text(v);
    let exact = std::iter::once(0)
        .chain(path.match_indices('/').map(|(at, _)| at))
        .chain(std::iter::once(path.len()))
        .map(|at| intern(&path[..at]));
    let star = path
        .char_indices()
        .map(|(at, _)| at)
        .chain(std::iter::once(path.len()))
        .map(|at| intern(&format!("{}*", &path[..at])));
    let mut keys: Vec<u32> = exact.chain(star).collect();
    keys.sort();
    keys.dedup();
    keys.into_iter().map(Val::Sym).collect()
}

fn grammar(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let mut out = Vals::new();
    for at in cx.arg(c, 0, env).iter().filter_map(|v| v.loc()) {
        let g = cx.tree(at.tree).grammar.clone();
        if !g.is_empty() {
            out.push(Val::Sym(intern(&g)));
        }
    }
    out
}

fn map_prefix<'s>(path: &'s str, o: &[String]) -> Cow<'s, str> {
    let (pat, to) = (o[0].as_str(), o[1].as_str());
    let mapped = match (pat.strip_suffix('*'), to.strip_suffix('*')) {
        (Some(p), Some(t)) => path.strip_prefix(p).map(|r| format!("{t}{r}")),
        _ => path
            .strip_prefix(pat)
            .filter(|r| r.is_empty() || r.starts_with('/'))
            .map(|r| format!("{to}{r}")),
    };
    mapped.map_or(Cow::Borrowed(""), Cow::Owned)
}

fn keep_last<'s>(s: &'s str, o: &[String]) -> Cow<'s, str> {
    let sep = o[0].as_str();
    let (segs, bytes) = (o[1].parse().unwrap_or(0), o[2].parse().unwrap_or(0));
    if sep.is_empty() || segs == 0 {
        return s.into();
    }
    let mut start = s
        .rmatch_indices(sep)
        .nth(segs - 1)
        .map_or(0, |(i, _)| i + sep.len());
    if s.len() - start > bytes {
        let min = s.ceil_char_boundary(s.len() - bytes);
        start = s[min..]
            .find(sep)
            .map(|i| min + i + sep.len())
            .filter(|&i| i < s.len())
            .unwrap_or(min);
    }
    s[start..].into()
}

fn stem<'s>(s: &'s str, _: &[String]) -> Cow<'s, str> {
    Path::new(s)
        .with_extension("")
        .to_string_lossy()
        .into_owned()
        .into()
}

fn collapse_index_fn(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let input = cx.arg(c, 0, env);
    let opts: Vec<String> = cx
        .arg(c, 1, env)
        .iter()
        .map(|&v| cx.text(v).into_owned())
        .collect();
    let mut out = Vals::new();
    for v in input {
        let s = cx.text(v);
        let mut res = s.as_ref();
        for name in &opts {
            if let Some(dir) = res
                .strip_suffix(name.as_str())
                .and_then(|p| p.strip_suffix('/'))
            {
                res = dir;
                break;
            }
            if res == name {
                res = "";
                break;
            }
        }
        out.push(Val::Sym(intern(res)));
    }
    out
}

/// Lightweight lexical def-use emitter for `build($ROOT, holds, opaques, wildcards, free)`.
fn ssa_build(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let Some(at) = cx.arg(c, 0, env).first().and_then(|v| v.loc()) else {
        return Vals::new();
    };
    let holds = cx
        .program
        .edges
        .iter()
        .position(|e| e == cx.sym(c, 1, env))
        .map(|k| k as u16);
    let free_tag = intern(cx.sym(c, 4, env));
    let (
        k_def,
        k_defname,
        k_bind,
        k_import,
        k_import_type,
        k_name,
        k_alias,
        k_callee,
        k_object,
        k_scope,
        k_lambda,
    ) = (
        intern("__def"),
        intern("__defname"),
        intern("__binding"),
        intern("__import"),
        intern("__import_type"),
        intern("__name"),
        intern("__alias"),
        intern("__callee"),
        intern("__object"),
        intern("__scope"),
        intern("__lambda"),
    );

    let (links, frees) = {
        let t = cx.tree(at.tree);
        if at.node != t.root {
            return Vals::new();
        }
        let mut scopes: Vec<FxHashMap<u32, u32>> = vec![FxHashMap::default()];
        let mut links: Vec<(u32, u32)> = Vec::new();
        let mut frees: Vec<u32> = Vec::new();

        #[allow(clippy::too_many_arguments)]
        fn predeclare(
            t: &Tree,
            n: u32,
            env: &mut FxHashMap<u32, u32>,
            k_def: u32,
            k_defname: u32,
            k_import: u32,
            k_import_type: u32,
            k_name: u32,
            k_alias: u32,
        ) {
            for k in t.kids(n) {
                let kind = t.nodes[k as usize].spec.kind;
                if kind == k_def {
                    if let Some(dn) = t
                        .kids(k)
                        .find(|&c| t.nodes[c as usize].spec.kind == k_defname)
                    {
                        let txt = t.text(dn);
                        if !txt.is_empty() {
                            env.insert(intern(txt), k);
                        }
                    }
                } else if kind == k_import || kind == k_import_type {
                    for c in t.kids(k) {
                        if t.nodes[c as usize].spec.kind == k_name {
                            let local = t
                                .kids(c)
                                .find(|&a| t.nodes[a as usize].spec.kind == k_alias)
                                .unwrap_or(c);
                            let txt = t.text(local);
                            if !txt.is_empty() && txt != "*" {
                                env.insert(intern(txt), c);
                            }
                        }
                    }
                }
            }
        }

        #[allow(clippy::too_many_arguments)]
        fn walk_ssa(
            t: &Tree,
            n: u32,
            scopes: &mut Vec<FxHashMap<u32, u32>>,
            links: &mut Vec<(u32, u32)>,
            frees: &mut Vec<u32>,
            k_def: u32,
            k_defname: u32,
            k_bind: u32,
            k_import: u32,
            k_import_type: u32,
            k_name: u32,
            k_alias: u32,
            k_callee: u32,
            k_object: u32,
            k_scope: u32,
            k_lambda: u32,
        ) {
            let kind = t.nodes[n as usize].spec.kind;
            let new_scope = kind == k_def || kind == k_scope || kind == k_lambda;
            if new_scope {
                let mut sc = FxHashMap::default();
                predeclare(
                    t,
                    n,
                    &mut sc,
                    k_def,
                    k_defname,
                    k_import,
                    k_import_type,
                    k_name,
                    k_alias,
                );
                scopes.push(sc);
            }
            if kind == k_bind {
                let txt = t.text(n);
                if !txt.is_empty() {
                    scopes.last_mut().expect("scope").insert(intern(txt), n);
                }
            } else if kind == k_callee || kind == k_object {
                let txt = t.text(n);
                if !txt.is_empty() {
                    let sym = intern(txt);
                    if let Some(&target) = scopes.iter().rev().find_map(|s| s.get(&sym)) {
                        links.push((n, target));
                    } else {
                        frees.push(n);
                    }
                }
            }
            for k in t.kids(n) {
                walk_ssa(
                    t,
                    k,
                    scopes,
                    links,
                    frees,
                    k_def,
                    k_defname,
                    k_bind,
                    k_import,
                    k_import_type,
                    k_name,
                    k_alias,
                    k_callee,
                    k_object,
                    k_scope,
                    k_lambda,
                );
            }
            if new_scope {
                scopes.pop();
            }
        }

        predeclare(
            t,
            at.node,
            &mut scopes[0],
            k_def,
            k_defname,
            k_import,
            k_import_type,
            k_name,
            k_alias,
        );
        walk_ssa(
            t,
            at.node,
            &mut scopes,
            &mut links,
            &mut frees,
            k_def,
            k_defname,
            k_bind,
            k_import,
            k_import_type,
            k_name,
            k_alias,
            k_callee,
            k_object,
            k_scope,
            k_lambda,
        );
        (links, frees)
    };

    if let Some(hk) = holds {
        for (from, to) in links {
            cx.link(
                hk,
                Loc::new(at.tree, from),
                Loc::new(at.tree, to),
                Box::new([]),
            );
        }
    }
    for site in frees {
        cx.set_tag(Loc::new(at.tree, site), free_tag, TRUE);
    }
    Val::Stop.one()
}

fn collect_yaml(dir: &Path, out: &mut Vec<(String, String)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for p in paths {
        if p.is_dir() {
            collect_yaml(&p, out);
        } else if p.extension().is_some_and(|e| e == "yaml")
            && p.file_name()
                .is_some_and(|n| n != "pipeline.yaml" && n != "tables.yaml")
            && let Ok(text) = std::fs::read_to_string(&p)
        {
            out.push((p.display().to_string(), text));
        }
    }
}

fn collect_repo_files(
    root: &Path,
    dir: &Path,
    langs: &[LangSpec],
    out: &mut Vec<(String, PathBuf)>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for p in paths {
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if matches!(
            name,
            ".git"
                | "target"
                | "node_modules"
                | ".venv"
                | "dist"
                | "build"
                | "vendor"
                | "tmp"
                | "public"
        ) {
            continue;
        }
        if p.is_dir() {
            collect_repo_files(root, &p, langs, out);
        } else if !name.ends_with(".min.js")
            && !name.ends_with(".bundle.js")
            && p.metadata().is_ok_and(|m| m.len() <= 1 << 20)
            && let Ok(rel) = p.strip_prefix(root)
        {
            let rel_s = rel.to_string_lossy().replace('\\', "/");
            if route_ext(&rel_s, langs).is_some() {
                out.push((rel_s, p));
            }
        }
    }
}

struct LiveSink<'a> {
    inner: &'a dyn EventSink,
}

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
            rss_mb,
            ns,
        } = &event
        {
            let _ = writeln!(
                std::io::stderr(),
                "  [{phase:12}] {mode:8} items={items:5} laps={laps} edges={edges:7} memos={memos:8} hits={hits:8} misses={misses:8} cyc={cycles:5} rss={rss_mb:5}MB ({:.1}ms)",
                *ns as f64 / 1e6
            );
        }
        self.inner.on(event);
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut repo = None;
    let mut config_root = PathBuf::from("crates/code-graph-incremental");
    let mut out_dir = None;
    let mut obs_dir = None;
    let mut check_ref = false;
    let mut edit_bench = false;
    let mut timeout_sec: u64 = 300;
    let mut max_rss_gb: u64 = 25;
    let mut max_memos: usize = 0;
    let mut drop_phase_memos = false;
    let mut item_budget_ms: u64 = 0;
    let mut max_item_edges: usize = 0;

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
    let repo = repo.ok_or("usage: tree-vm-next <REPO_DIR> [--rules DIR] [--out DIR] [--observe DIR] [--timeout-sec N] [--max-rss-gb N] [--max-memos N] [--drop-phase-memos] [--check-reference] [--edit-bench]")?;

    let abort = Arc::new(AtomicBool::new(false));
    {
        let abort = abort.clone();
        let started = Instant::now();
        let soft_mb = max_rss_gb * 1024;
        let hard_mb = (max_rss_gb + 1) * 1024;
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
                if rss >= soft_mb {
                    let _ = writeln!(
                        std::io::stderr(),
                        "WATCHDOG ABORT: RSS {rss}MB >= {soft_mb}MB (flushing & exiting)"
                    );
                    abort.store(true, Ordering::Relaxed);
                    return;
                }
                if timeout_sec > 0 && started.elapsed().as_secs() >= timeout_sec {
                    let _ = writeln!(
                        std::io::stderr(),
                        "WATCHDOG ABORT: timeout {timeout_sec}s reached (flushing & exiting)"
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
    collect_yaml(&config_root.join("config/rules"), &mut modules);
    collect_yaml(&config_root.join("config/lib"), &mut modules);
    collect_yaml(&config_root.join("langs"), &mut modules);

    let langs = languages();
    let scopes: Vec<(String, Vec<String>)> = langs
        .iter()
        .map(|l| {
            let sees = if matches!(l.scope, "typescript" | "tsx" | "jsx" | "javascript") {
                vec![
                    "typescript".into(),
                    "tsx".into(),
                    "jsx".into(),
                    "javascript".into(),
                ]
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
        "loaded plan: {} modules, {} phases ({} local-rewrite, {} fixpoint) in {:.1}ms",
        modules.len(),
        plan.phases.len(),
        plan.phases.iter().filter(|p| p.local_rewrite).count(),
        plan.phases.iter().filter(|p| !p.local_rewrite).count(),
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
        "parsed {} files ({} raw AST nodes) in {:.1}ms | rss={}MB",
        parsed.len(),
        total_nodes,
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
    let build_state = |reference_mode: bool| -> State {
        let mut st = State {
            bits: plan.bits.clone(),
            reference_mode,
            max_memos,
            drop_phase_memos,
            observe_evals,
            item_budget_ms,
            max_item_edges,
            abort: Some(abort.clone()),
            ..Default::default()
        };
        let names: Vec<String> = parsed.iter().map(|(n, _, _, _)| n.clone()).collect();
        for (_, scope, tree, _) in &parsed {
            st.add_tree(tree.clone(), files_set, *scope);
        }
        st.add_tree(build_project_tree(&names), project_set, 0);
        st
    };

    let obs = obs_dir.as_deref().map(TsvEventSink::new).transpose()?;
    let base_sink: &dyn EventSink = match &obs {
        Some(s) => s,
        None => &NoopSink,
    };
    let live_sink = LiveSink { inner: base_sink };
    let event_sink: &dyn EventSink = &live_sink;

    let vec_out = VecSink::default();
    let file_out = match &out_dir {
        Some(d) => {
            std::fs::create_dir_all(d)?;
            Some(FileSink::create(&d.join("output.tsv"))?)
        }
        None => None,
    };
    let out_sink: &dyn OutputSink = match &file_out {
        Some(f) => f,
        None => &vec_out,
    };

    let mut state = build_state(false);
    let run_t0 = Instant::now();
    run_pipeline(&plan, &mut state, &mount, out_sink, event_sink);
    let cold_ms = run_t0.elapsed().as_secs_f64() * 1e3;
    if let Some(f) = &file_out {
        f.flush()?;
    }
    if let Some(o) = &obs {
        o.flush()?;
    }

    let compacted_nodes: usize = state.items.iter().map(|i| i.tree.nodes.len()).sum();
    let out_bytes: Vec<u8> = match &out_dir {
        Some(d) => std::fs::read(d.join("output.tsv"))?,
        None => vec_out.0.lock().expect("out").clone(),
    };
    let mut shapes: BTreeMap<String, usize> = BTreeMap::new();
    for line in std::str::from_utf8(&out_bytes)?.lines() {
        if let Some(sh) = line
            .split('\t')
            .next()
            .and_then(|s| s.strip_prefix("shape="))
        {
            *shapes.entry(sh.to_owned()).or_default() += 1;
        }
    }
    let _ = writeln!(
        std::io::stderr(),
        "COLD RUN: {:.1}ms | nodes {} -> {} (after dissolve+compact) | edges: {} | memos: {} | output: {} bytes ({} rows)",
        cold_ms,
        total_nodes,
        compacted_nodes,
        state.rel.edge_count(),
        state.crag.len(),
        out_bytes.len(),
        shapes.values().sum::<usize>(),
    );
    for (k, v) in &shapes {
        let _ = writeln!(std::io::stderr(), "  shape={k}: {v}");
    }

    if check_ref {
        let mut ref_state = build_state(true);
        let ref_out = VecSink::default();
        let ref_t0 = Instant::now();
        run_pipeline(&plan, &mut ref_state, &mount, &ref_out, &NoopSink);
        let ref_ms = ref_t0.elapsed().as_secs_f64() * 1e3;
        let ref_bytes = ref_out.0.lock().expect("ref").clone();
        if ref_bytes == out_bytes {
            let _ = writeln!(
                std::io::stderr(),
                "REFERENCE CHECK: PASS (byte-for-byte identical, ref took {:.1}ms vs cached {:.1}ms)",
                ref_ms,
                cold_ms
            );
        } else {
            let mut a: Vec<&str> = std::str::from_utf8(&out_bytes)?.lines().collect();
            let mut b: Vec<&str> = std::str::from_utf8(&ref_bytes)?.lines().collect();
            a.sort();
            b.sort();
            let _ = writeln!(
                std::io::stderr(),
                "REFERENCE CHECK: DIFF! cached={} lines, ref={} lines, sorted_eq={}",
                a.len(),
                b.len(),
                a == b
            );
        }
    }

    if edit_bench && !parsed.is_empty() {
        let (name, _scope, _tree, bytes) = &parsed[0];
        let lang = route_ext(name, &langs).expect("lang");
        let mut edited = bytes.to_vec();
        edited.extend_from_slice(b"\n// incremental edit\n");
        let new_tree = parse_ts(lang, name, edited.into()).expect("reparse");
        let inc_t0 = Instant::now();
        state.replace_tree(0, new_tree);
        let inc_out = VecSink::default();
        run_pipeline(&plan, &mut state, &mount, &inc_out, event_sink);
        let inc_ms = inc_t0.elapsed().as_secs_f64() * 1e3;
        if let Some(o) = &obs {
            o.flush()?;
        }
        let _ = writeln!(
            std::io::stderr(),
            "INCREMENTAL 1-FILE EDIT ({name}): {:.2}ms ({:.1}x faster than cold {:.1}ms) | output_eq={}",
            inc_ms,
            cold_ms / inc_ms.max(0.01),
            cold_ms,
            *inc_out.0.lock().expect("inc") == out_bytes,
        );
    }

    Ok(())
}
