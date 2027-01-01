use std::borrow::Cow;
use std::sync::Arc;

use rustc_hash::FxHashSet;
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::{Loc, Val, Vals, dedup};
use tree_vm_next::modules::{Module, NativeSpec};
use tree_vm_next::session::DepKey;
use tree_vm_next::tree::NONE;
use tree_vm_next::vm::{Args, View, Writes};

use crate::frontend::sync::parse_with;
use crate::frontend::{GRAMMAR_TAG, ParseLimits};
use crate::language::Language;

pub struct Code;

impl Module for Code {
    fn name(&self) -> &'static str {
        "code"
    }

    fn functions(&self) -> Vec<NativeSpec> {
        vec![
            NativeSpec::mutates_tree("parse", parse),
            NativeSpec::non_local("instances", instances),
            NativeSpec::pure("instance", instance),
            NativeSpec::pure("nodes", nodes),
            NativeSpec::pure("aligned", aligned),
            NativeSpec::pure("map_prefix", |v, w, a| edit(v, w, a, 2, map_prefix)),
            NativeSpec::non_local("prefix_patterns", prefix_patterns),
            NativeSpec::pure("keep_last", |v, w, a| edit(v, w, a, 3, keep_last)),
            NativeSpec::pure("stem", |v, w, a| edit(v, w, a, 0, stem)),
            NativeSpec::pure("grammar", grammar),
            NativeSpec::pure("collapse_index", collapse_index_fn),
            NativeSpec::non_local("elsewhere", |v, w, a| filter_files(v, w, a, false)),
            NativeSpec::non_local("in_files", |v, w, a| filter_files(v, w, a, true)),
        ]
    }
}

fn arg_str(view: &View<'_>, writes: &mut Writes, args: &Args<'_>, pos: usize) -> String {
    let sym = args
        .arg(pos)
        .first()
        .map_or(Sym::EMPTY, |&v| view.symbol(writes, v));
    view.resolve(sym).as_str().to_owned()
}

fn parse(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    let grammar_name = arg_str(view, writes, args, 1);
    let mount_kind = args
        .arg(2)
        .first()
        .copied()
        .map_or(Sym::inline("__mount"), |v| view.symbol(writes, v));
    let Some(host_lang) = Language::named(view.scope_name()) else {
        return Vals::new();
    };
    let Some(target) =
        Language::named(&grammar_name).or_else(|| Language::from_alias(&grammar_name))
    else {
        return Vals::new();
    };
    if !host_lang.embeds().iter().any(|e| e == target.name()) {
        return Vals::new();
    }
    let Some(sub_scope) = view.scope_index(target.name()) else {
        return Vals::new();
    };
    for &val in args.arg(0) {
        if !writes.tick(1) {
            break;
        }
        let Some(loc) = val.loc() else { continue };
        let text = view.text(writes, val).into_owned();
        let name = view.item_name(loc.tree).to_owned();
        if let Some((sub, _)) = parse_with(
            target,
            Arc::from(text.into_bytes()),
            &name,
            ParseLimits::default(),
        ) {
            writes.graft(view, loc, mount_kind, &sub, sub_scope as u32);
        }
    }
    Vals::new()
}

fn edit(
    view: &View<'_>,
    writes: &mut Writes,
    args: &Args<'_>,
    n: usize,
    f: for<'s> fn(&'s str, &[String]) -> Cow<'s, str>,
) -> Vals {
    let opts: Vec<String> = (1..=n).map(|i| arg_str(view, writes, args, i)).collect();
    let mut out = Vals::new();
    for &v in args.arg(0) {
        let s = view.text(writes, v);
        let r = f(&s, &opts);
        if !r.is_empty() {
            out.push(Val::Str(view.intern(&r)));
        }
    }
    out
}

fn collapse_index_fn(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    let input = args.arg(0);
    let set = args.arg(1);
    let opts: Vec<String> = set
        .iter()
        .map(|v| view.text(writes, *v).into_owned())
        .collect();
    let mut out = Vals::new();
    for &v in input {
        let s = view.text(writes, v);
        out.push(Val::Str(view.intern(&collapse_index(&s, &opts))));
    }
    out
}

fn instances(_: &View<'_>, _: &mut Writes, args: &Args<'_>) -> Vals {
    args.arg(0)
        .iter()
        .copied()
        .filter(|v| matches!(v, Val::Marked(_)))
        .collect()
}

fn instance(_: &View<'_>, _: &mut Writes, args: &Args<'_>) -> Vals {
    args.arg(0)
        .iter()
        .filter_map(|v| v.loc())
        .map(Val::Marked)
        .collect()
}

fn nodes(_: &View<'_>, _: &mut Writes, args: &Args<'_>) -> Vals {
    args.arg(0)
        .iter()
        .filter_map(|v| v.loc())
        .map(Val::Node)
        .collect()
}

fn aligned(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    let counterparts: Vec<Loc> = args.arg(0).iter().filter_map(|v| v.loc()).collect();
    let mut out = Vals::new();
    for at in args.arg(1).iter().filter_map(|v| v.loc()) {
        writes.read_key(DepKey::Tree(at.tree));
        let tree = view.tree(writes, at.tree);
        let parent = tree.parent(at.node);
        if parent == NONE {
            continue;
        }
        let kind = tree.kind_slot(at.node);
        let ordinal = tree
            .kids(parent)
            .filter(|&sibling| tree.kind_slot(sibling) == kind)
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

fn prefix_patterns(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    let Some(v) = args.arg(0).first().copied() else {
        return Vals::new();
    };
    let path = view.text(writes, v);
    let exact = std::iter::once(0)
        .chain(path.match_indices('/').map(|(at, _)| at))
        .chain(std::iter::once(path.len()))
        .map(|at| view.intern(&path[..at]));
    let star = path
        .char_indices()
        .map(|(at, _)| at)
        .chain(std::iter::once(path.len()))
        .map(|at| view.intern(&format!("{}*", &path[..at])));
    let mut keys: Vec<Sym> = exact.chain(star).collect();
    keys.sort();
    keys.dedup();
    keys.into_iter().map(Val::Str).collect()
}

fn grammar(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    let grammar_sym = view.intern(GRAMMAR_TAG);
    let mut out = Vals::new();
    for at in args.arg(0).iter().filter_map(|v| v.loc()) {
        writes.read_key(DepKey::Tree(at.tree));
        let root = view.tree(writes, at.tree).root;
        if let Some(val) = view.node_tag(writes, Loc::new(at.tree, root), grammar_sym) {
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
    let trimmed = s.trim_end_matches('/');
    if trimmed.is_empty() {
        return s.into();
    }
    let base = trimmed.rfind('/').map_or(0, |i| i + 1);
    match trimmed[base..].rfind('.') {
        Some(dot) if dot > 0 => trimmed[..base + dot].into(),
        _ => trimmed.into(),
    }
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

fn filter_files(view: &View<'_>, writes: &mut Writes, args: &Args<'_>, keep: bool) -> Vals {
    let input = args.arg(0);
    if input.is_empty() {
        return Vals::new();
    }
    let raw = args.arg(1);
    if !raw.iter().any(|v| v.loc().is_some()) {
        return if keep {
            Vals::new()
        } else {
            dedup(input.iter().copied().collect())
        };
    }
    let set: Option<FxHashSet<_>> =
        (input.len() > 4 && raw.len() > 16).then(|| raw.iter().filter_map(|v| v.loc()).collect());
    let trees: Option<FxHashSet<_>> = set.as_ref().map(|s| s.iter().map(|l| l.tree).collect());
    dedup(
        input
            .iter()
            .copied()
            .filter(|v| {
                v.loc().is_some_and(|l| {
                    let hit = match (&set, &trees) {
                        (Some(s), Some(t)) => {
                            t.contains(&l.tree) && s.contains(&view.root_of(writes, l))
                        }
                        _ => {
                            let mut root = None;
                            raw.iter().filter_map(|fv| fv.loc()).any(|f| {
                                f.tree == l.tree
                                    && f == *root.get_or_insert_with(|| view.root_of(writes, l))
                            })
                        }
                    };
                    hit == keep
                })
            })
            .collect(),
    )
}
