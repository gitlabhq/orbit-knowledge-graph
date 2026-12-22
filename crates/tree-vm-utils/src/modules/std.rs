use std::borrow::Cow;
use std::io::Write;
use std::sync::Arc;

use regex::{Regex, RegexBuilder};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use tree_vm_next::base::hash;
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::{Loc, Val, Vals, dedup, live};
use tree_vm_next::modules::Module;
use tree_vm_next::session::DepKey;
use tree_vm_next::tree::{NAMED_FLAG, NONE};
use tree_vm_next::vm::{Args, Cx, LookupKey, LookupSpec, Native};

pub struct Std;

impl Module for Std {
    fn name(&self) -> &'static str {
        "std"
    }

    fn functions(&self) -> Vec<(&'static str, Native)> {
        vec![
            ("edge", edge),
            ("emit", emit),
            ("group", group),
            ("count", |_, a| Val::Int(a.live(0).count() as i64).one()),
            ("only", |_, a| {
                let v = dedup(a.live(0).collect());
                if v.len() == 1 { v } else { Vals::new() }
            }),
            ("min_by", |cx, a| pick(cx, a, false)),
            ("max_by", |cx, a| pick(cx, a, true)),
            ("reach", reach),
            ("text", text),
            ("attr", attr),
        ]
    }
}

macro_rules! syms {
    ($($id:ident = $s:literal),* $(,)?) => { $(const $id: Sym = Sym::inline($s);)* };
}
syms! {
    S_CHILD = "child", S_PARENT = "parent", S_SCOPE = "scope", S_DOT = ".",
    S_JOIN = "join", S_LEN = "length", S_MATCH = "match", S_SPLIT = "split",
    S_REGEX = "regex", S_LOWER = "lower", S_STRIP = "strip",
    S_KIND = "kind", S_SLINE = "start_line", S_ELINE = "end_line", S_SCOL = "start_col",
    S_ECOL = "end_col", S_SBYTE = "start_byte", S_EBYTE = "end_byte", S_ID = "id",
    S_REF = "ref", S_TREE = "tree", S_SPAN = "span", S_SIB = "sibling",
}

#[inline]
fn arg_sym(cx: &mut Cx<'_>, args: &Args<'_>, pos: usize) -> Sym {
    args.arg(pos).first().map_or(Sym::EMPTY, |&v| cx.symbol(v))
}

fn apply_arg(cx: &mut Cx<'_>, func: Option<&Vals>, val: Vals) -> Vals {
    match func.and_then(|v| v.first().copied()) {
        Some(c @ Val::Code(_)) => cx.call_code(c, &[val]),
        Some(_) => func.cloned().unwrap_or_default(),
        None => Vals::new(),
    }
}

fn edge(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let Some(Val::Int(kind)) = args.arg(0).first().copied() else {
        return Val::Stop.one();
    };
    let from = args.arg(1);
    if args.live(1).next().is_none() || args.live(2).next().is_none() {
        return Val::Stop.one();
    }
    for target in args.live(2) {
        if !cx.tick(1) {
            break;
        }
        let Some(to_loc) = target.loc() else { continue };
        let mut rows: SmallVec<[SmallVec<[Val; 4]>; 2]> = smallvec::smallvec![SmallVec::new()];
        for attr in args.pos.iter().skip(3) {
            let mut vals = live(apply_arg(cx, Some(attr), target.one()));
            if vals.is_empty() {
                vals.push(Val::Stop);
            }
            rows = rows
                .iter()
                .flat_map(|row| {
                    vals.iter().map(move |&v| {
                        let mut next = row.clone();
                        next.push(v);
                        next
                    })
                })
                .collect();
        }
        for from_loc in from.iter().filter_map(|v| v.loc()) {
            for row in &rows {
                cx.link(kind as u16, from_loc, to_loc, row);
            }
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    if !args.named_keys.is_empty() {
        cx.write_kv(args.named_keys, args.named_vals);
    } else if let Some(&first) = args.arg(0).first() {
        cx.with_transient_strings(|cx| {
            if matches!(first, Val::Code(_)) {
                live(cx.call_code(first, &[]))
                    .into_iter()
                    .for_each(|v| cx.write_out(v));
            } else {
                args.live(0).for_each(|v| cx.write_out(v));
            }
        });
    }
    Val::Stop.one()
}

fn group(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let mut groups: Vec<Vals> = Vec::new();
    let mut by_key: FxHashMap<String, usize> = FxHashMap::default();
    for val in args.live(0) {
        if !cx.tick(1) {
            break;
        }
        for kv in apply_arg(cx, args.pos.get(1), val.one()) {
            let key = cx.text(kv);
            if key.is_empty() {
                continue;
            }
            if let Some(&slot) = by_key.get(key.as_str()) {
                let members = &mut groups[slot];
                if members.last() != Some(&val) {
                    members.push(val);
                }
            } else {
                let slot = groups.len();
                by_key.insert(key.into_owned(), slot);
                groups.push(val.one());
            }
        }
    }
    let reduce = args.pos.get(2).and_then(|v| v.first().copied());
    let mut out = Vals::new();
    for members in groups {
        if !cx.tick(1) {
            break;
        }
        let members = dedup(members);
        match reduce {
            Some(c @ Val::Code(_)) => out.extend(cx.call_code(c, &[members])),
            _ => out.extend(members),
        }
    }
    dedup(out)
}

fn pick(cx: &mut Cx<'_>, args: &Args<'_>, want_max: bool) -> Vals {
    let mut best: Option<(Option<Val>, Val)> = None;
    for val in args.live(0) {
        if !cx.tick(1) {
            break;
        }
        let key = apply_arg(cx, args.pos.get(1), val.one()).first().copied();
        let better = best.is_none_or(|(bk, _)| match (key, bk) {
            (Some(a), Some(b)) => {
                let ord = match (a, b) {
                    (Val::Int(a), Val::Int(b)) => a.cmp(&b),
                    (Val::Str(a), b) => {
                        let ra = cx.resolve(a);
                        ra.as_str().cmp(&cx.text(b))
                    }
                    (a, Val::Str(b)) => {
                        let rb = cx.resolve(b);
                        cx.text(a).as_str().cmp(rb.as_str())
                    }
                    (a, b) => cx.text(a).into_owned().as_str().cmp(&cx.text(b)),
                };
                if want_max { ord.is_gt() } else { ord.is_lt() }
            }
            (Some(_), None) => true,
            (None, _) => false,
        });
        if better {
            best = Some((key, val));
        }
    }
    best.map(|e| e.1.one()).unwrap_or_default()
}

fn reach_opts(args: &Args<'_>, mut depth: usize) -> (Option<Val>, usize, Option<Val>) {
    let (mut lambda, mut stop) = (None, None);
    for vals in args.pos.iter().skip(2) {
        match vals.first().copied() {
            Some(c @ Val::Code(_)) => lambda = Some(c),
            Some(Val::Int(n)) => depth = n as usize,
            Some(p @ Val::Pat(_)) => stop = Some(p),
            _ => {}
        }
    }
    (lambda, depth, stop)
}

fn syms_from(vals: Option<&[Val]>) -> SmallVec<[Sym; 2]> {
    vals.into_iter()
        .flatten()
        .filter_map(|v| match *v {
            Val::Str(s) => Some(s),
            _ => None,
        })
        .collect()
}

fn scope_owner(cx: &mut Cx<'_>, at: Loc, scope_kinds: &[Sym]) -> Loc {
    let tree = cx.tree(at.tree);
    let frozen = tree.is_frozen();
    for (hops, a) in tree.ancestors(at.node).enumerate() {
        if scope_kinds.contains(&tree.kind(a)) || tree.nodes[a as usize].parent == NONE {
            return Loc::new(at.tree, a);
        }
        if frozen && hops >= 15 {
            break;
        }
    }
    let key = hash(&(
        at.tree,
        cx.session.items[at.tree as usize].version,
        scope_kinds,
    ));
    let owners = cx.cached::<Box<[u32]>>(
        key,
        |t| t.len() * 4 + 32,
        |cx| {
            let tree = cx.tree(at.tree);
            let mut out = vec![0u32; tree.nodes.len()];
            for (i, node) in tree.nodes.iter().enumerate() {
                out[i] = if node.parent == NONE || scope_kinds.contains(&tree.kind(i as u32)) {
                    i as u32
                } else {
                    out[node.parent as usize]
                };
            }
            out.into_boxed_slice()
        },
    );
    Loc::new(at.tree, owners[at.node as usize])
}

fn reach(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let from = args.arg(0);
    if let Some(pat @ Val::Pat(_)) = args.pos.get(1).and_then(|v| v.first().copied()) {
        cx.tick(6);
        let (_, _, stop) = reach_opts(args, usize::MAX);
        let site = match args.named(Sym::inline("site")).and_then(|v| v.first()) {
            Some(Val::Int(n)) => *n as u64,
            _ => 0,
        };
        let by = args
            .named(Sym::inline("by"))
            .and_then(|v| v.first().copied());
        let key_arg = args.named(Sym::inline("key"));
        let mut wanted: SmallVec<[Sym; 2]> = SmallVec::new();
        let key = match key_arg {
            None => LookupKey::None,
            Some([c @ Val::Code(_)]) => LookupKey::Lazy(*c),
            Some(vs) => {
                wanted.extend(vs.iter().map(|&v| cx.symbol(v)));
                LookupKey::Eager(&wanted)
            }
        };
        let stop_kinds = syms_from(args.named(Sym::inline("stop_kinds")));
        return cx.lookup(&LookupSpec {
            site,
            target: from,
            pat,
            by,
            key,
            stop,
            stop_kinds: &stop_kinds,
        });
    }

    let (step, edge_step) = match args.pos.get(1).and_then(|v| v.first().copied()) {
        Some(Val::Int(p)) => (Sym::EMPTY, Some(((p >> 8) as u16, (p & 0xff) as usize))),
        Some(Val::Str(sym)) => (sym, None),
        _ => (Sym::EMPTY, None),
    };
    let (lambda, depth, stop) = reach_opts(args, usize::MAX);
    if edge_step.is_some() || step == S_SCOPE {
        cx.tick(6);
    }
    let scope_kinds = syms_from(args.named(Sym::inline("scope_kinds")));
    let without = match args.named(Sym::inline("without")).and_then(|v| v.first()) {
        Some(Val::Int(n)) => Some(*n as usize),
        _ => None,
    };

    if depth == 1
        && lambda.is_none()
        && let [only] = from
        && let Some(loc) = only.loc()
    {
        if !cx.tick(2) {
            return Vals::new();
        }
        return match (step, edge_step) {
            (S_PARENT, _) => cx.up(loc, 1).map_or_else(Vals::new, |p| Val::Node(p).one()),
            (S_SCOPE, _) => cx.up(loc, 1).map_or_else(Vals::new, |p| {
                Val::Node(scope_owner(cx, p, &scope_kinds)).one()
            }),
            (S_CHILD, _) => {
                cx.read_key(DepKey::Tree(loc.tree));
                cx.tree(loc.tree)
                    .kids(loc.node)
                    .map(|k| Val::Node(Loc::new(loc.tree, k)))
                    .collect()
            }
            (_, Some((kind, slot))) => {
                let out: Vals = cx
                    .edges(kind, loc, slot)
                    .into_iter()
                    .filter(|(_, a)| {
                        without.is_none_or(|w| a.get(w).is_none_or(|v| *v == Val::Stop))
                    })
                    .map(|(to, _)| Val::Node(to))
                    .collect();
                if out.len() > 1 { dedup(out) } else { out }
            }
            _ => Vals::new(),
        };
    }

    let mut level = cx.roots(from);
    let mut seen = FxHashSet::default();
    let mut out = Vals::new();
    for hop in 0..depth {
        if !cx.tick(1) {
            break;
        }
        let mut next = Vec::new();
        for loc in level {
            if !cx.tick(1) || (hop > 0 && stop.is_some_and(|sp| cx.match_pat(sp, loc))) {
                continue;
            }
            let mut push = |t: Loc| {
                if seen.insert(t) {
                    next.push(t);
                }
            };
            match (step, edge_step) {
                (S_CHILD, _) => {
                    cx.read_key(DepKey::Tree(loc.tree));
                    let tree = cx.tree(loc.tree);
                    for k in tree.kids(loc.node) {
                        push(Loc::new(loc.tree, k));
                    }
                }
                (S_PARENT, _) => {
                    if let Some(p) = cx.up(loc, 1) {
                        push(p);
                    }
                }
                (S_SCOPE, _) => {
                    if let Some(p) = cx.up(loc, 1) {
                        push(scope_owner(cx, p, &scope_kinds));
                    }
                }
                (_, Some((kind, slot))) => {
                    for (to, a) in cx.edges(kind, loc, slot) {
                        if without.is_none_or(|w| a.get(w).is_none_or(|v| *v == Val::Stop)) {
                            push(to);
                        }
                    }
                }
                _ => {}
            }
        }
        if next.is_empty() {
            break;
        }
        let vals: Vals = next.iter().map(|&l| Val::Node(l)).collect();
        match lambda {
            Some(code) => {
                let got = live(cx.call_code(code, &[vals]));
                if !got.is_empty() {
                    return got;
                }
            }
            None => out.extend(vals),
        }
        level = next;
    }
    if lambda.is_some() { Vals::new() } else { out }
}

fn cached_regex(cx: &mut Cx<'_>, pat_sym: Sym) -> Arc<Regex> {
    cx.cached(
        hash(&pat_sym),
        |_| 4096,
        |cx| {
            let raw = cx.resolve(pat_sym);
            let trimmed = raw.trim_matches('"');
            RegexBuilder::new(trimmed)
                .size_limit(1 << 20)
                .build()
                .unwrap_or_else(|_| Regex::new("$^").expect("fallback regex"))
        },
    )
}

fn text(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let input = args.arg(0);
    if input.is_empty() {
        return Vals::new();
    }
    let op = if args.pos.len() <= 1 {
        Sym::EMPTY
    } else {
        arg_sym(cx, args, 1)
    };
    let a_sym = if args.pos.len() > 2 {
        arg_sym(cx, args, 2)
    } else {
        Sym::EMPTY
    };
    let a_s = matches!(op, S_JOIN | S_SPLIT | S_STRIP).then(|| cx.resolve(a_sym));
    let b_s = (op == S_REGEX && args.pos.len() > 3).then(|| {
        let sym = arg_sym(cx, args, 3);
        cx.resolve(sym)
    });
    let (arg_a, arg_b) = (a_s.as_deref().unwrap_or(""), b_s.as_deref().unwrap_or(""));
    let pat_inline = (op == S_REGEX).then(|| a_sym.decode_inline()).flatten();
    let pat = pat_inline.as_deref().map(|s| s.trim_matches('"'));
    let no_ref = op == S_REGEX && !arg_b.contains('$');
    let fast_byte = no_ref.then_some(pat).flatten().and_then(|p| match p {
        "\\\\" => Some(b'\\'),
        "\\t" => Some(b'\t'),
        "\\n" => Some(b'\n'),
        "\\r" => Some(b'\r'),
        _ => None,
    });
    let is_anchor = no_ref && matches!(pat, Some("^" | "$"));
    let compiled_re = ((op == S_MATCH && a_sym != S_DOT)
        || (op == S_REGEX && !is_anchor && fast_byte.is_none()))
    .then(|| cached_regex(cx, a_sym));

    let mut out = Vals::new();
    let mut joined = String::new();
    for val in args.live(0) {
        if !cx.tick(1) {
            break;
        }
        match op {
            Sym::EMPTY => out.extend(cx.str_of(val)),
            S_JOIN => {
                let s = cx.text(val);
                if !s.is_empty() {
                    if !joined.is_empty() {
                        joined += arg_a;
                    }
                    joined += &s;
                }
            }
            S_LEN => out.push(Val::Int(cx.text(val).len() as i64)),
            S_MATCH => {
                let s = cx.text(val);
                let ok = match &compiled_re {
                    Some(re) => re.is_match(&s),
                    None => s.bytes().any(|b| b != b'\n'),
                };
                if ok {
                    out.push(val);
                }
            }
            S_SPLIT => {
                let owned = cx.text(val).into_owned();
                out.extend(owned.split(arg_a).filter_map(|p| cx.str_val(p)));
            }
            S_REGEX | S_LOWER | S_STRIP => {
                let replaced = match (op, fast_byte, &compiled_re) {
                    (S_LOWER, ..) => Some(cx.text(val).to_lowercase()),
                    (S_STRIP, ..) => cx.text(val).strip_prefix(arg_a).map(str::to_owned),
                    (_, Some(b), _) => {
                        let s = cx.text(val);
                        s.as_bytes()
                            .contains(&b)
                            .then(|| s.replace(b as char, arg_b))
                    }
                    (_, None, None) if arg_b.is_empty() => None,
                    (_, None, None) => {
                        let s = cx.text(val);
                        Some(if pat == Some("^") {
                            format!("{arg_b}{s}")
                        } else {
                            format!("{s}{arg_b}")
                        })
                    }
                    (_, None, Some(re)) => match re.replace_all(&cx.text(val), arg_b) {
                        Cow::Borrowed(_) => None,
                        Cow::Owned(o) => Some(o),
                    },
                };
                out.extend(match replaced {
                    Some(t) => cx.str_val(&t),
                    None => cx.str_of(val),
                });
            }
            _ => {}
        }
    }
    if !joined.is_empty() {
        out.extend(cx.str_val(&joined));
    }
    if matches!(op, S_MATCH | S_LEN) {
        out
    } else {
        dedup(out)
    }
}

fn attr(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let input = args.arg(0);
    if input.is_empty() {
        return Vals::new();
    }
    let name = arg_sym(cx, args, 1);
    let mut out = Vals::new();
    for loc in input.iter().filter_map(|v| v.loc()) {
        if !cx.tick(1) {
            break;
        }
        cx.read_key(DepKey::Tree(loc.tree));
        let got = match name {
            S_KIND => Some(Val::Str(cx.tree(loc.tree).kind(loc.node))),
            S_SLINE | S_ELINE | S_SCOL | S_ECOL => {
                let (s, e) = cx.span(loc);
                let end = matches!(name, S_ELINE | S_ECOL);
                let col = usize::from(matches!(name, S_SCOL | S_ECOL));
                Some(Val::Int(
                    cx.position(loc, if end { e } else { s }, end)[col],
                ))
            }
            S_SBYTE => Some(Val::Int(cx.span(loc).0 as i64)),
            S_EBYTE => Some(Val::Int(cx.span(loc).1 as i64)),
            S_ID => Some(Val::Int(loc.node as i64)),
            S_REF => pair_val(cx, loc.tree, loc.node),
            S_TREE => Some(Val::Str(cx.session.items[loc.tree as usize].name_sym)),
            S_SPAN => {
                let (s, e) = cx.span(loc);
                pair_val(cx, s, e)
            }
            S_SIB => {
                let tree = cx.tree(loc.tree);
                let p = tree.nodes[loc.node as usize].parent;
                (p != NONE).then(|| {
                    let n = tree
                        .kids(p)
                        .take_while(|&k| k != loc.node)
                        .filter(|&k| tree.nodes[k as usize].flags & NAMED_FLAG != 0)
                        .count();
                    Val::Int(n as i64)
                })
            }
            _ => None,
        };
        out.extend(got);
    }
    dedup(out)
}

fn pair_val(cx: &mut Cx<'_>, a: u32, b: u32) -> Option<Val> {
    let mut buf = [0u8; 24];
    let mut cur = std::io::Cursor::new(&mut buf[..]);
    let _ = write!(cur, "{a}:{b}");
    let len = cur.position() as usize;
    let text = std::str::from_utf8(&buf[..len]).ok()?;
    cx.str_val(text)
}
