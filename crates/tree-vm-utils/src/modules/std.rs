use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::Arc;

use regex::Regex;
use rustc_hash::{FxHashMap, FxHashSet};

use tree_vm_next::base::symbols::{Sym, SymStr};
use tree_vm_next::base::val::{Loc, Val, Vals, dedup, live};
use tree_vm_next::ir::{Call, Elem, Env, Expr, QuerySpec};
use tree_vm_next::modules::Module;
use tree_vm_next::session::DepKey;
use tree_vm_next::tree::{NAMED_FLAG, NONE};
use tree_vm_next::vm::{Cx, Native};

pub struct Std;

impl Module for Std {
    fn name(&self) -> &'static str {
        "std"
    }

    fn functions(&self) -> Vec<(&'static str, Native)> {
        vec![
            ("union", union_fn),
            ("intersect", |cx, call, env| filter(cx, call, env, true)),
            ("difference", |cx, call, env| filter(cx, call, env, false)),
            ("map", map_fn),
            ("find", find_fn),
            ("group", group),
            ("count", |cx, call, env| {
                Val::Int(live(cx.arg(call, 0, env)).len() as i64).one()
            }),
            ("only", |cx, call, env| {
                let vals = dedup(live(cx.arg(call, 0, env)));
                if vals.len() == 1 { vals } else { Vals::new() }
            }),
            ("min_by", |cx, call, env| pick(cx, call, env, false)),
            ("max_by", |cx, call, env| pick(cx, call, env, true)),
            ("reach", reach),
            ("text", text),
            ("attr", attr),
        ]
    }
}

fn union_fn(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let mut out = Vals::new();
    for idx in 0..call.args.len() {
        out.extend(cx.arg(call, idx, env));
    }
    settle(out)
}

fn map_fn(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let mut out = Vals::new();
    for val in live(cx.arg(call, 0, env)) {
        out.extend(cx.apply(call.args.get(1), env, val.one()));
    }
    settle(out)
}

fn find_fn(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    for val in live(cx.arg(call, 0, env)) {
        let got = live(cx.apply(call.args.get(1), env, val.one()));
        if !got.is_empty() {
            return got;
        }
    }
    Vals::new()
}

fn settle(vals: Vals) -> Vals {
    let has_stop = vals.contains(&Val::Stop);
    let mut out = dedup(live(vals));
    if out.is_empty() && has_stop {
        out.push(Val::Stop);
    }
    out
}

fn term_arg(call: &Call, index: usize) -> Option<&Arc<Elem>> {
    match call.args.get(index) {
        Some(Expr::Term(term)) => Some(term),
        _ => None,
    }
}

fn lit_sym(cx: &mut Cx<'_>, expr: Option<&Expr>) -> Option<Sym> {
    match expr {
        Some(Expr::Lit(vals)) => vals.first().map(|&val| cx.symbol(val)),
        _ => None,
    }
}

fn reach_options(call: &Call, mut depth: usize) -> (Option<&Expr>, usize, Option<&Elem>) {
    let mut lambda = None;
    let mut stop = None;
    for arg in call.args.iter().skip(2) {
        match arg {
            Expr::Lambda(..) => lambda = Some(arg),
            Expr::Lit(vals) if let Some(Val::Int(num)) = vals.first() => depth = *num as usize,
            Expr::Term(term) => stop = Some(&**term),
            _ => {}
        }
    }
    (lambda, depth, stop)
}

fn filter(cx: &mut Cx<'_>, call: &Call, env: &mut Env, keep: bool) -> Vals {
    let mut current = dedup(live(cx.arg(call, 0, env)));
    for idx in 1..call.args.len() {
        if current.is_empty() {
            break;
        }
        current = match term_arg(call, idx) {
            Some(term) => {
                let mark = env.len();
                current
                    .into_iter()
                    .filter(|val| {
                        env.truncate(mark);
                        let ok =
                            matches!(val, Val::Node(loc) if cx.matches(term, *loc, env) == keep);
                        env.truncate(mark);
                        ok
                    })
                    .collect()
            }
            None => {
                let other = cx.arg(call, idx, env);
                if other.len() > 16 {
                    let set: FxHashSet<Val> = other.iter().copied().collect();
                    current
                        .into_iter()
                        .filter(|val| set.contains(val) == keep)
                        .collect()
                } else {
                    current
                        .into_iter()
                        .filter(|val| other.contains(val) == keep)
                        .collect()
                }
            }
        };
    }
    current
}

fn group(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let mut groups: Vec<(String, Vals)> = Vec::new();
    for val in live(cx.arg(call, 0, env)) {
        for key_val in cx.apply(call.args.get(1), env, val.one()) {
            let key = cx.text(key_val).into_owned();
            if key.is_empty() {
                continue;
            }
            match groups.iter_mut().find(|entry| entry.0 == key) {
                Some(entry) if !entry.1.contains(&val) => entry.1.push(val),
                Some(_) => {}
                None => groups.push((key, val.one())),
            }
        }
    }
    let reduce = match call.args.get(2) {
        Some(Expr::Call(nested)) => Some((nested.f, nested.args.as_slice())),
        expr => lit_sym(cx, expr).map(|func| (func, [].as_slice())),
    };
    let mut out = Vals::new();
    for (_, members) in groups {
        match reduce {
            Some((func, extra)) => {
                let args = std::iter::once(Expr::Lit(members))
                    .chain(extra.iter().cloned())
                    .collect();
                let reduce_call = Expr::Call(Arc::new(Call {
                    f: func,
                    args,
                    ..Default::default()
                }));
                out.extend(cx.eval(&reduce_call, env));
            }
            None => out.extend(members),
        }
    }
    dedup(out)
}

fn pick(cx: &mut Cx<'_>, call: &Call, env: &mut Env, want_max: bool) -> Vals {
    let mut best: Option<(Option<Val>, Val)> = None;
    for val in live(cx.arg(call, 0, env)) {
        let key = cx.apply(call.args.get(1), env, val.one()).first().copied();
        let better = best.is_none_or(|(best_key, _)| {
            let ordering = match (key, best_key) {
                (Some(Val::Int(a)), Some(Val::Int(b))) => a.cmp(&b),
                (Some(Val::Str(a)), Some(b)) => {
                    let ra = cx.resolve(a);
                    ra.as_str().cmp(&cx.text(b))
                }
                (Some(a), Some(Val::Str(b))) => {
                    let rb = cx.resolve(b);
                    cx.text(a).as_str().cmp(rb.as_str())
                }
                (Some(a), Some(b)) => cx.text(a).into_owned().as_str().cmp(&cx.text(b)),
                (a, b) => b.is_some().cmp(&a.is_some()),
            };
            if want_max {
                ordering.is_gt()
            } else {
                ordering.is_lt()
            }
        });
        if better {
            best = Some((key, val));
        }
    }
    best.map(|entry| entry.1.one()).unwrap_or_default()
}

fn reach(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let from = cx.arg(call, 0, env);
    if let Some(pattern) = term_arg(call, 1) {
        cx.add_steps(6);
        let (_, depth, stop) = reach_options(call, usize::MAX);
        let by = call.named("by");
        let wanted = call.named("key").map(|key_expr| {
            cx.eval(key_expr, env)
                .iter()
                .map(|&val| cx.symbol(val))
                .collect::<Vec<_>>()
        });
        let spec = QuerySpec {
            site: call.id as u64,
            target: &from,
            pattern,
            by,
            key: wanted.as_deref(),
            depth,
            stop,
            free: &call.free,
        };
        return cx.lookup(&spec, env);
    }

    let field = call
        .named("field")
        .map(|expr| lit_sym(cx, Some(expr)).unwrap_or(Sym::EMPTY));
    let step_sym = lit_sym(cx, call.args.get(1));
    let step = step_sym.map_or(SymStr::EMPTY, |sym| cx.resolve(sym));
    let step_str = step.as_str();
    let (lambda, depth, stop) = reach_options(call, field.map_or(usize::MAX, |_| 1));
    let (edge_sym, attr_sym) = match step_str.split_once('.') {
        Some((edge_name, attr_name)) => (
            Some(Sym::from_str(edge_name)),
            Some(Sym::from_str(attr_name)),
        ),
        None => (step_sym, None),
    };
    let kind = edge_sym.and_then(|sym| cx.plan.ir.edges.iter().position(|&edge| edge == sym));
    if kind.is_some() || step_str == "scope" {
        cx.add_steps(6);
    }
    let attr_pos = |sym: Sym| cx.plan.ir.attrs.iter().position(|&attr| attr == sym);
    let slot = attr_sym.and_then(attr_pos).map_or(0, |idx| idx + 1);
    let without = lit_sym(cx, call.named("without")).and_then(attr_pos);

    let mut level = cx.roots(&from);
    let mut seen = FxHashSet::default();
    let mut out = Vals::new();
    let mark = env.len();

    for hop in 0..depth {
        let mut next = Vec::new();
        for loc in level {
            if hop > 0
                && stop.is_some_and(|stop_pat| {
                    let hit = cx.matches(stop_pat, loc, env);
                    env.truncate(mark);
                    hit
                })
            {
                continue;
            }
            let reached: Vec<Loc> = match (field, step_str, kind) {
                (Some(_), ..) | (_, "child", _) => {
                    cx.read_key(DepKey::Tree(loc.tree));
                    let tree = cx.tree(loc.tree);
                    tree.kids(loc.node)
                        .filter(|&kid| field.is_none_or(|f| tree.field(kid) == f))
                        .map(|kid| Loc::new(loc.tree, kid))
                        .collect()
                }
                (_, "parent" | "scope", _) => cx
                    .up(loc, 1)
                    .into_iter()
                    .map(|parent| {
                        if step_str == "scope" {
                            cx.owner(parent)
                        } else {
                            parent
                        }
                    })
                    .collect(),
                (_, _, Some(kind_idx)) => cx
                    .edges(kind_idx as u16, loc, slot)
                    .into_iter()
                    .filter(|(_, attrs)| {
                        without.is_none_or(|w| attrs.get(w).is_none_or(|val| *val == Val::Stop))
                    })
                    .map(|(to, _)| to)
                    .collect(),
                _ => Vec::new(),
            };
            next.extend(reached.into_iter().filter(|target| seen.insert(*target)));
        }
        if next.is_empty() {
            break;
        }
        let vals: Vals = next.iter().map(|&loc| Val::Node(loc)).collect();
        match lambda {
            Some(body) => {
                let got = live(cx.apply(Some(body), env, vals));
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

const MAX_REGEX_CACHE: usize = 256;

fn with_regex<R>(pattern: &str, run: impl FnOnce(&Regex) -> R) -> R {
    thread_local! {
        static CACHE: RefCell<FxHashMap<String, Regex>> = RefCell::default();
    }
    CACHE.with(|cell| {
        let mut map = cell.borrow_mut();
        if let Some(re) = map.get(pattern) {
            return run(re);
        }
        if map.len() >= MAX_REGEX_CACHE {
            map.clear();
        }
        let compiled = Regex::new(pattern.trim_matches('"'))
            .unwrap_or_else(|_| Regex::new("$^").expect("fallback regex"));
        let re = map.entry(pattern.to_owned()).or_insert(compiled);
        run(re)
    })
}

fn text(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let input = live(cx.arg(call, 0, env));
    let op_sym = cx.sym(call, 1, env);
    let arg_a_sym = cx.sym(call, 2, env);
    let arg_b_sym = cx.sym(call, 3, env);
    let op = op_sym.as_str();
    let arg_a = arg_a_sym.as_str();
    let arg_b = arg_b_sym.as_str();

    let pattern = arg_a.trim_matches('"');
    let fast_byte = (op == "regex" && !arg_b.contains('$'))
        .then_some(pattern)
        .and_then(|pat| match pat {
            "\\\\" => Some(b'\\'),
            "\\t" => Some(b'\t'),
            "\\n" => Some(b'\n'),
            "\\r" => Some(b'\r'),
            _ => None,
        });
    let is_anchor = op == "regex" && matches!(pattern, "^" | "$") && !arg_b.contains('$');
    let use_regex = !is_anchor && fast_byte.is_none() && matches!(op, "regex" | "match");

    let mut out = Vals::new();
    let mut joined = String::new();
    for val in input {
        match op {
            "" => out.extend(cx.str_of(val)),
            "join" => {
                let s = cx.text(val);
                if !s.is_empty() {
                    if !joined.is_empty() {
                        joined += arg_a;
                    }
                    joined += &s;
                }
            }
            "length" => out.push(Val::Int(cx.text(val).len() as i64)),
            "match" => {
                if with_regex(arg_a, |re| re.is_match(&cx.text(val))) {
                    out.push(val);
                }
            }
            "split" => {
                let owned = cx.text(val).into_owned();
                out.extend(owned.split(arg_a).filter_map(|part| cx.str_val(part)));
            }
            "regex" | "lower" | "strip" => {
                let replaced = match (op, fast_byte, use_regex) {
                    ("lower", ..) => Some(cx.text(val).to_lowercase()),
                    ("strip", ..) => cx.text(val).strip_prefix(arg_a).map(str::to_owned),
                    ("regex", Some(needle), _) => {
                        let s = cx.text(val);
                        s.as_bytes()
                            .contains(&needle)
                            .then(|| s.replace(needle as char, arg_b))
                    }
                    ("regex", None, false) if arg_b.is_empty() => None,
                    ("regex", None, false) => {
                        let s = cx.text(val);
                        Some(if pattern == "^" {
                            format!("{arg_b}{s}")
                        } else {
                            format!("{s}{arg_b}")
                        })
                    }
                    ("regex", None, true) => {
                        let s = cx.text(val);
                        match with_regex(arg_a, |re| re.replace_all(&s, arg_b)) {
                            Cow::Borrowed(_) => None,
                            Cow::Owned(owned) => Some(owned),
                        }
                    }
                    _ => None,
                };
                out.extend(match replaced {
                    Some(text_val) => cx.str_val(&text_val),
                    None => cx.str_of(val),
                });
            }
            _ => {}
        }
    }
    out.extend(cx.str_val(&joined));
    if matches!(op, "match" | "length") {
        out
    } else {
        dedup(out)
    }
}

fn attr(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let input = live(cx.arg(call, 0, env));
    let tag = call
        .named("tag")
        .map(|expr| lit_sym(cx, Some(expr)).unwrap_or(Sym::EMPTY));
    let name_sym = if tag.is_none() {
        cx.sym(call, 1, env)
    } else {
        SymStr::EMPTY
    };
    let name = name_sym.as_str();
    let mut out = Vals::new();
    for loc in input.iter().filter_map(|val| val.loc()) {
        let got = if let Some(tag_key) = tag {
            cx.node_tag(loc, tag_key)
        } else if name == "text" {
            cx.str_of(Val::Node(loc))
        } else {
            cx.read_key(DepKey::Tree(loc.tree));
            match name {
                "kind" => Some(Val::Str(cx.tree(loc.tree).kind(loc.node))),
                "start_line" => {
                    let (start, _) = cx.span(loc);
                    Some(Val::Int(cx.position(loc, start, false)[0]))
                }
                "end_line" => {
                    let (_, end) = cx.span(loc);
                    Some(Val::Int(cx.position(loc, end, true)[0]))
                }
                "start_col" => {
                    let (start, _) = cx.span(loc);
                    Some(Val::Int(cx.position(loc, start, false)[1]))
                }
                "end_col" => {
                    let (_, end) = cx.span(loc);
                    Some(Val::Int(cx.position(loc, end, true)[1]))
                }
                "start_byte" => Some(Val::Int(cx.span(loc).0 as i64)),
                "end_byte" => Some(Val::Int(cx.span(loc).1 as i64)),
                "id" => Some(Val::Int(loc.node as i64)),
                "ref" => cx.str_val(&format!("{}:{}", loc.tree, loc.node)),
                "tree" => Some(Val::Str(
                    cx.session.intern(&cx.session.items[loc.tree as usize].name),
                )),
                "span" => {
                    let (start, end) = cx.span(loc);
                    cx.str_val(&format!("{start}:{end}"))
                }
                "sibling" => {
                    let tree = cx.tree(loc.tree);
                    let parent = tree.nodes[loc.node as usize].parent;
                    (parent != NONE).then(|| {
                        let count = tree
                            .kids(parent)
                            .take_while(|&kid| kid != loc.node)
                            .filter(|&kid| tree.nodes[kid as usize].flags & NAMED_FLAG != 0)
                            .count();
                        Val::Int(count as i64)
                    })
                }
                _ => None,
            }
        };
        out.extend(got);
    }
    dedup(out)
}
