use std::borrow::Cow;

use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use tree_vm_next::base::symbols::{ROOT, Sym};
use tree_vm_next::base::val::{Loc, Val, Vals, dedup, live};
use tree_vm_next::ir::{Call, Env};
use tree_vm_next::modules::Module;
use tree_vm_next::session::DepKey;
use tree_vm_next::tree::NONE;
use tree_vm_next::vm::{Cx, Native};

use crate::frontend::GRAMMAR_TAG;

pub struct Code;

impl Module for Code {
    fn name(&self) -> &'static str {
        "code"
    }

    fn functions(&self) -> Vec<(&'static str, Native)> {
        vec![
            ("instances", instances),
            ("instance", instance),
            ("nodes", nodes),
            ("aligned", aligned),
            ("map_prefix", |cx, c, env| edit(cx, c, env, 2, map_prefix)),
            ("prefix_patterns", prefix_patterns),
            ("keep_last", |cx, c, env| edit(cx, c, env, 3, keep_last)),
            ("stem", |cx, c, env| edit(cx, c, env, 0, stem)),
            ("grammar", grammar),
            ("collapse_index", collapse_index_fn),
            ("file", file_fn),
            ("elsewhere", |cx, c, env| filter_files(cx, c, env, false)),
            ("in_files", |cx, c, env| filter_files(cx, c, env, true)),
        ]
    }
}

fn edit(
    cx: &mut Cx<'_>,
    c: &Call,
    env: &mut Env,
    n: usize,
    f: for<'s> fn(&'s str, &[String]) -> Cow<'s, str>,
) -> Vals {
    let input = cx.arg(c, 0, env);
    let opts: Vec<String> = (1..=n)
        .map(|i| cx.sym(c, i, env).as_str().to_owned())
        .collect();
    let session = cx.session;
    let mut out = Vals::new();
    for v in input {
        if v == Val::Stop {
            continue;
        }
        let s = cx.text(v);
        let r = f(&s, &opts);
        if !r.is_empty() {
            out.push(Val::Str(session.intern(&r)));
        }
    }
    out
}

fn collapse_index_fn(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let input = cx.arg(c, 0, env);
    let set = cx.arg(c, 1, env);
    let opts: Vec<String> = set.iter().map(|v| cx.text(*v).into_owned()).collect();
    let session = cx.session;
    let mut out = Vals::new();
    for v in input {
        let s = cx.text(v);
        out.push(Val::Str(session.intern(&collapse_index(&s, &opts))));
    }
    out
}

fn instances(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    cx.arg(c, 0, env)
        .into_iter()
        .filter(|v| matches!(v, Val::Marked(_)))
        .collect()
}

fn instance(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    cx.arg(c, 0, env)
        .into_iter()
        .filter_map(|v| v.loc())
        .map(Val::Marked)
        .collect()
}

fn nodes(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    cx.arg(c, 0, env)
        .into_iter()
        .filter_map(|v| v.loc())
        .map(Val::Node)
        .collect()
}

fn aligned(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let counterparts: Vec<Loc> = cx.arg(c, 0, env).iter().filter_map(|v| v.loc()).collect();
    let mut out = Vals::new();
    for at in cx.arg(c, 1, env).iter().filter_map(|v| v.loc()) {
        cx.read_key(DepKey::Tree(at.tree));
        let tree = cx.tree(at.tree);
        let parent = tree.nodes[at.node as usize].parent;
        if parent == NONE {
            continue;
        }
        let kind = tree.nodes[at.node as usize].kind;
        let ordinal = tree
            .kids(parent)
            .filter(|&sibling| tree.nodes[sibling as usize].kind == kind)
            .position(|sibling| sibling == at.node);
        let found = ordinal
            .and_then(|n| counterparts.get(n))
            .map(|&l| Val::Node(l));
        if let Some(v) = found.filter(|v| !out.contains(v)) {
            out.push(v);
        }
    }
    out
}

fn prefix_patterns(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let Some(v) = cx.arg(c, 0, env).first().copied() else {
        return Vals::new();
    };
    let session = cx.session;
    let path = cx.text(v);
    let exact = std::iter::once(0)
        .chain(path.match_indices('/').map(|(at, _)| at))
        .chain(std::iter::once(path.len()))
        .map(|at| session.intern(&path[..at]));
    let star = path
        .char_indices()
        .map(|(at, _)| at)
        .chain(std::iter::once(path.len()))
        .map(|at| session.intern(&format!("{}*", &path[..at])));
    let mut keys: Vec<Sym> = exact.chain(star).collect();
    keys.sort();
    keys.dedup();
    keys.into_iter().map(Val::Str).collect()
}

fn grammar(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let grammar_sym = cx.intern(GRAMMAR_TAG);
    let mut out = Vals::new();
    for at in cx.arg(c, 0, env).iter().filter_map(|v| v.loc()) {
        cx.read_key(DepKey::Tree(at.tree));
        let root = cx.tree(at.tree).root;
        if let Some(val) = cx.node_tag(Loc::new(at.tree, root), grammar_sym) {
            out.push(val);
        }
    }
    out
}

fn map_prefix<'s>(path: &'s str, o: &[String]) -> Cow<'s, str> {
    let (pattern, to) = (o[0].as_str(), o[1].as_str());
    let mapped = match (pattern.strip_suffix('*'), to.strip_suffix('*')) {
        (Some(prefix), Some(target)) => path
            .strip_prefix(prefix)
            .map(|rest| format!("{target}{rest}")),
        _ => path
            .strip_prefix(pattern)
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
            .map(|rest| format!("{to}{rest}")),
    };
    mapped.map_or(Cow::Borrowed(""), Cow::Owned)
}

fn keep_last<'s>(s: &'s str, o: &[String]) -> Cow<'s, str> {
    let sep = o[0].as_str();
    let (segments, bytes) = (
        o[1].parse::<usize>().unwrap_or(0),
        o[2].parse::<usize>().unwrap_or(0),
    );
    if sep.is_empty() || segments == 0 {
        return s.into();
    }
    let mut start = s
        .rmatch_indices(sep)
        .nth(segments - 1)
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
    std::path::Path::new(s)
        .with_extension("")
        .to_string_lossy()
        .into_owned()
        .into()
}

fn collapse_index<'s>(s: &'s str, o: &[String]) -> Cow<'s, str> {
    for name in o {
        let name = name.as_str();
        if let Some(dir) = s.strip_suffix(name).and_then(|p| p.strip_suffix('/')) {
            return dir.into();
        }
        if s == name {
            return "".into();
        }
    }
    s.into()
}

fn file_loc(cx: &mut Cx<'_>, l: Loc) -> Loc {
    cx.read_key(DepKey::Tree(l.tree));
    let t = cx.tree(l.tree);
    let r = if t.mounts.is_empty() {
        t.root
    } else {
        t.ancestors(l.node)
            .find(|&n| cx.raw_tag(Loc::new(l.tree, n), ROOT).is_some())
            .unwrap_or(t.root)
    };
    Loc::new(l.tree, r)
}

fn file_fn(cx: &mut Cx<'_>, c: &Call, env: &mut Env) -> Vals {
    let xs = live(cx.arg(c, 0, env));
    dedup(
        xs.into_iter()
            .filter_map(Val::loc)
            .map(|l| Val::Node(file_loc(cx, l)))
            .collect(),
    )
}

fn filter_files(cx: &mut Cx<'_>, c: &Call, env: &mut Env, keep: bool) -> Vals {
    let xs = live(cx.arg(c, 0, env));
    if xs.is_empty() {
        return xs;
    }
    let locs: SmallVec<[Loc; 16]> = live(cx.arg(c, 1, env))
        .into_iter()
        .filter_map(Val::loc)
        .collect();
    if locs.is_empty() {
        return if keep { Vals::new() } else { dedup(xs) };
    }
    let set: Option<FxHashSet<_>> = (locs.len() > 16).then(|| locs.iter().copied().collect());
    let trees: Option<FxHashSet<_>> = set.as_ref().map(|s| s.iter().map(|l| l.tree).collect());
    dedup(
        xs.into_iter()
            .filter(|v| {
                v.loc().is_some_and(|l| {
                    let hit = match (&set, &trees) {
                        (Some(s), Some(t)) => t.contains(&l.tree) && s.contains(&file_loc(cx, l)),
                        _ => {
                            locs.iter().any(|f| f.tree == l.tree) && locs.contains(&file_loc(cx, l))
                        }
                    };
                    hit == keep
                })
            })
            .collect(),
    )
}
