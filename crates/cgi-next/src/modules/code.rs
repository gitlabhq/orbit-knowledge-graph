use std::borrow::Cow;
use std::sync::Arc;

use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use tree_vm_next::base::symbols::{ROOT, Sym};
use tree_vm_next::base::val::{Loc, Val, Vals, dedup, live};
use tree_vm_next::modules::Module;
use tree_vm_next::session::DepKey;
use tree_vm_next::tree::NONE;
use tree_vm_next::vm::{Args, Cx, Native};

use crate::frontend::GRAMMAR_TAG;
use crate::frontend::sync::parse_with;
use crate::language::Language;

pub struct Code;

impl Module for Code {
    fn name(&self) -> &'static str {
        "code"
    }

    fn functions(&self) -> Vec<(&'static str, Native)> {
        vec![
            ("parse", parse),
            ("instances", instances),
            ("instance", instance),
            ("nodes", nodes),
            ("aligned", aligned),
            ("map_prefix", |cx, a| edit(cx, a, 2, map_prefix)),
            ("prefix_patterns", prefix_patterns),
            ("keep_last", |cx, a| edit(cx, a, 3, keep_last)),
            ("stem", |cx, a| edit(cx, a, 0, stem)),
            ("grammar", grammar),
            ("collapse_index", collapse_index_fn),
            ("file", file_fn),
            ("elsewhere", |cx, a| filter_files(cx, a, false)),
            ("in_files", |cx, a| filter_files(cx, a, true)),
        ]
    }
}

fn arg_str(cx: &mut Cx<'_>, args: &Args<'_>, pos: usize) -> String {
    let sym = args.arg(pos).first().map_or(Sym::EMPTY, |&v| cx.symbol(v));
    cx.resolve(sym).as_str().to_owned()
}

fn parse(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let targets = live(args.arg(0));
    let grammar_name = arg_str(cx, args, 1);
    let mount_kind = args
        .named(Sym::inline("mount_kind"))
        .and_then(|v| v.first().copied())
        .map_or(Sym::inline("__mount"), |v| cx.symbol(v));
    let host_name = &cx.plan.program.scope_names[cx.scope];
    let Some(host_lang) = Language::named(host_name) else {
        return Val::Stop.one();
    };
    let Some(target) =
        Language::named(&grammar_name).or_else(|| Language::from_alias(&grammar_name))
    else {
        return Val::Stop.one();
    };
    if !host_lang.embeds().iter().any(|e| e == target.name()) {
        return Val::Stop.one();
    }
    let Some(sub_scope) = cx
        .plan
        .program
        .scope_names
        .iter()
        .position(|s| s == target.name())
    else {
        return Val::Stop.one();
    };
    for val in targets {
        if !cx.tick(1) {
            break;
        }
        let Some(loc) = val.loc() else { continue };
        let text = cx.text(val).into_owned();
        let name = cx.session.items[loc.tree as usize].name.clone();
        if let Some(sub) = parse_with(target, Arc::from(text.into_bytes()), &name, 0) {
            cx.graft(loc, mount_kind, &sub, sub_scope as u32);
        }
    }
    Val::Stop.one()
}

fn edit(
    cx: &mut Cx<'_>,
    args: &Args<'_>,
    n: usize,
    f: for<'s> fn(&'s str, &[String]) -> Cow<'s, str>,
) -> Vals {
    let input = args.arg(0);
    let opts: Vec<String> = (1..=n).map(|i| arg_str(cx, args, i)).collect();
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

fn collapse_index_fn(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let input = args.arg(0);
    let set = args.arg(1);
    let opts: Vec<String> = set.iter().map(|v| cx.text(*v).into_owned()).collect();
    let session = cx.session;
    let mut out = Vals::new();
    for v in input {
        let s = cx.text(v);
        out.push(Val::Str(session.intern(&collapse_index(&s, &opts))));
    }
    out
}

fn instances(_: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    args.arg(0)
        .into_iter()
        .filter(|v| matches!(v, Val::Marked(_)))
        .collect()
}

fn instance(_: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    args.arg(0)
        .into_iter()
        .filter_map(|v| v.loc())
        .map(Val::Marked)
        .collect()
}

fn nodes(_: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    args.arg(0)
        .into_iter()
        .filter_map(|v| v.loc())
        .map(Val::Node)
        .collect()
}

fn aligned(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let counterparts: Vec<Loc> = args.arg(0).iter().filter_map(|v| v.loc()).collect();
    let mut out = Vals::new();
    for at in args.arg(1).iter().filter_map(|v| v.loc()) {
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

fn prefix_patterns(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let Some(v) = args.arg(0).first().copied() else {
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

fn grammar(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let grammar_sym = cx.intern(GRAMMAR_TAG);
    let mut out = Vals::new();
    for at in args.arg(0).iter().filter_map(|v| v.loc()) {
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

fn file_fn(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let xs = live(args.arg(0));
    dedup(
        xs.into_iter()
            .filter_map(Val::loc)
            .map(|l| Val::Node(file_loc(cx, l)))
            .collect(),
    )
}

fn filter_files(cx: &mut Cx<'_>, args: &Args<'_>, keep: bool) -> Vals {
    let xs = live(args.arg(0));
    if xs.is_empty() {
        return xs;
    }
    let locs: SmallVec<[Loc; 16]> = live(args.arg(1)).into_iter().filter_map(Val::loc).collect();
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
