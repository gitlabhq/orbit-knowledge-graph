use std::borrow::Cow;
use std::cell::RefCell;
use std::io::Write;
use std::rc::Rc;
use std::sync::LazyLock;

use quick_cache::sync::Cache as QuickCache;
use quick_cache::{OptionsBuilder, Weighter};
use regex::{Regex, RegexBuilder};
use rustc_hash::{FxBuildHasher, FxHashMap};
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::{Val, Vals, dedup};
use tree_vm_next::modules::{Module, NativeSpec};
use tree_vm_next::session::DepKey;
use tree_vm_next::tree::NONE;
use tree_vm_next::vm::{Args, View, Writes};

pub(crate) const FN_PICK_MIN: &str = "__pick_min";
pub(crate) const FN_PICK_MAX: &str = "__pick_max";
pub(crate) const FN_GROUP_SLICE: &str = "__group_slice";

pub struct Std;

impl Module for Std {
    fn name(&self) -> &'static str {
        "std"
    }

    fn functions(&self) -> Vec<NativeSpec> {
        vec![
            NativeSpec::pure("count", |_, _, a| Val::Int(a.arg(0).len() as i64).one()),
            NativeSpec::pure("only", |_, _, a| {
                let xs = a.arg(0);
                let max = match a.arg(1).first() {
                    Some(Val::Int(n)) if *n > 0 => *n as usize,
                    _ => 1,
                };
                if xs.len() <= 1 {
                    return xs.iter().copied().collect();
                }
                let v = dedup(xs.iter().copied().collect());
                if v.len() <= max { v } else { Vals::new() }
            }),
            NativeSpec::pure("text", text),
            NativeSpec::pure("attr", attr),
            NativeSpec::pure(FN_PICK_MIN, |v, w, a| pick(v, w, a, false)),
            NativeSpec::pure(FN_PICK_MAX, |v, w, a| pick(v, w, a, true)),
            NativeSpec::pure(FN_GROUP_SLICE, group_slice),
        ]
    }
}

fn group_slice(_: &View<'_>, _: &mut Writes, args: &Args<'_>) -> Vals {
    let Some(&target) = args.arg(2).first() else {
        return Vals::new();
    };
    let out: Vals = args
        .arg(0)
        .iter()
        .zip(args.arg(1).iter())
        .filter(|&(_, key)| *key == target)
        .map(|(&val, _)| val)
        .collect();
    dedup(out)
}

macro_rules! syms {
    ($($id:ident = $s:literal),* $(,)?) => { $(const $id: Sym = Sym::inline($s);)* };
}
syms! {
    S_DOT = ".", S_JOIN = "join", S_LEN = "length", S_MATCH = "match", S_SPLIT = "split",
    S_REGEX = "regex", S_LOWER = "lower", S_STRIP = "strip",
    S_KIND = "kind", S_SLINE = "start_line", S_ELINE = "end_line", S_SCOL = "start_col",
    S_ECOL = "end_col", S_SBYTE = "start_byte", S_EBYTE = "end_byte", S_ID = "id",
    S_REF = "ref", S_TREE = "tree", S_SPAN = "span", S_SIB = "sibling",
}

#[derive(Clone, Default)]
struct RegexWeighter;

impl Weighter<Sym, Regex> for RegexWeighter {
    #[inline]
    fn weight(&self, _: &Sym, re: &Regex) -> u64 {
        (re.as_str().len() * 128 + 16 * 1024) as u64
    }
}

static REGEX_CACHE: LazyLock<QuickCache<Sym, Regex, RegexWeighter, FxBuildHasher>> =
    LazyLock::new(|| {
        let opts = OptionsBuilder::new()
            .shards(8)
            .weight_capacity(16 * 1024 * 1024)
            .estimated_items_capacity(256)
            .build()
            .expect("regex cache options");
        QuickCache::with_options(opts, RegexWeighter, FxBuildHasher, Default::default())
    });

thread_local! {
    static TLS_REGEX: RefCell<FxHashMap<Sym, Rc<Regex>>> = RefCell::new(FxHashMap::default());
}

fn cached_regex(view: &View<'_>, pat_sym: Sym) -> Rc<Regex> {
    TLS_REGEX.with(|cell| {
        let mut map = cell.borrow_mut();
        if let Some(re) = map.get(&pat_sym) {
            return Rc::clone(re);
        }
        let re = REGEX_CACHE
            .get_or_insert_with(&pat_sym, || -> Result<Regex, std::convert::Infallible> {
                let raw = view.resolve(pat_sym);
                let trimmed = raw.trim_matches('"');
                let re = RegexBuilder::new(trimmed)
                    .size_limit(1 << 20)
                    .build()
                    .unwrap_or_else(|_| Regex::new("$^").expect("fallback regex"));
                Ok(re)
            })
            .expect("infallible");
        if map.len() >= 256 {
            map.clear();
        }
        let rc = Rc::new(re);
        map.insert(pat_sym, Rc::clone(&rc));
        rc
    })
}

#[inline]
fn arg_sym(view: &View<'_>, writes: &mut Writes, args: &Args<'_>, pos: usize) -> Sym {
    args.arg(pos)
        .first()
        .map_or(Sym::EMPTY, |&v| view.symbol(writes, v))
}

fn pick(view: &View<'_>, writes: &mut Writes, args: &Args<'_>, want_max: bool) -> Vals {
    let vals = args.arg(0);
    let keys = args.arg(1);
    let mut best: Option<(Option<Val>, Val)> = None;
    for (&val, &raw_key) in vals.iter().zip(keys.iter()) {
        if !writes.tick(1) {
            break;
        }
        let key = (raw_key != Val::Str(Sym::EMPTY)).then_some(raw_key);
        let better = best.is_none_or(|(bk, _)| match (key, bk) {
            (Some(a), Some(b)) => {
                let ord = match (a, b) {
                    (Val::Int(a), Val::Int(b)) => a.cmp(&b),
                    (Val::Str(a), b) => {
                        let ra = view.resolve(a);
                        ra.as_str().cmp(&view.text(writes, b))
                    }
                    (a, Val::Str(b)) => {
                        let rb = view.resolve(b);
                        view.text(writes, a).as_str().cmp(rb.as_str())
                    }
                    (a, b) => view
                        .text(writes, a)
                        .into_owned()
                        .as_str()
                        .cmp(&view.text(writes, b)),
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

fn text(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    let input = args.arg(0);
    if input.is_empty() {
        return Vals::new();
    }
    let op = if args.len() <= 1 {
        Sym::EMPTY
    } else {
        arg_sym(view, writes, args, 1)
    };
    let a_sym = if args.len() > 2 {
        arg_sym(view, writes, args, 2)
    } else {
        Sym::EMPTY
    };
    let a_s = matches!(op, S_JOIN | S_SPLIT | S_STRIP).then(|| view.resolve(a_sym));
    let b_s = (op == S_REGEX && args.len() > 3).then(|| {
        let sym = arg_sym(view, writes, args, 3);
        view.resolve(sym)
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
    .then(|| cached_regex(view, a_sym));

    let mut out = Vals::new();
    let mut joined = String::new();
    for &val in input {
        if !writes.tick(1) {
            break;
        }
        match op {
            Sym::EMPTY => out.extend(view.str_of(writes, val)),
            S_JOIN => {
                let s = view.text(writes, val);
                if !s.is_empty() {
                    if !joined.is_empty() {
                        joined += arg_a;
                    }
                    joined += &s;
                }
            }
            S_LEN => out.push(Val::Int(view.text(writes, val).len() as i64)),
            S_MATCH => {
                let s = view.text(writes, val);
                let ok = match &compiled_re {
                    Some(re) => re.is_match(&s),
                    None => s.bytes().any(|b| b != b'\n'),
                };
                if ok {
                    out.push(val);
                }
            }
            S_SPLIT => {
                let owned = view.text(writes, val).into_owned();
                out.extend(owned.split(arg_a).filter_map(|p| view.str_val(p)));
            }
            S_REGEX | S_LOWER | S_STRIP => {
                let replaced = match (op, fast_byte, &compiled_re) {
                    (S_LOWER, ..) => Some(view.text(writes, val).to_lowercase()),
                    (S_STRIP, ..) => view
                        .text(writes, val)
                        .strip_prefix(arg_a)
                        .map(str::to_owned),
                    (_, Some(b), _) => {
                        let s = view.text(writes, val);
                        s.as_bytes()
                            .contains(&b)
                            .then(|| s.replace(b as char, arg_b))
                    }
                    (_, None, None) if arg_b.is_empty() => None,
                    (_, None, None) => {
                        let s = view.text(writes, val);
                        Some(if pat == Some("^") {
                            format!("{arg_b}{s}")
                        } else {
                            format!("{s}{arg_b}")
                        })
                    }
                    (_, None, Some(re)) => match re.replace_all(&view.text(writes, val), arg_b) {
                        Cow::Borrowed(_) => None,
                        Cow::Owned(o) => Some(o),
                    },
                };
                out.extend(match replaced {
                    Some(t) => view.str_val(&t),
                    None => view.str_of(writes, val),
                });
            }
            _ => {}
        }
    }
    if !joined.is_empty() {
        out.extend(view.str_val(&joined));
    }
    if matches!(op, S_MATCH | S_LEN) {
        out
    } else {
        dedup(out)
    }
}

fn attr(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    let input = args.arg(0);
    if input.is_empty() {
        return Vals::new();
    }
    let name = arg_sym(view, writes, args, 1);
    let mut out = Vals::new();
    for loc in input.iter().filter_map(|v| v.loc()) {
        if !writes.tick(1) {
            break;
        }
        writes.read_key(DepKey::Tree(loc.tree));
        let got = match name {
            S_KIND => Some(Val::Str(view.tree(writes, loc.tree).kind(loc.node))),
            S_SLINE | S_ELINE | S_SCOL | S_ECOL => {
                let (s, e) = view.span(writes, loc);
                let end = matches!(name, S_ELINE | S_ECOL);
                let col = usize::from(matches!(name, S_SCOL | S_ECOL));
                Some(Val::Int(
                    view.position(writes, loc, if end { e } else { s }, end)[col],
                ))
            }
            S_SBYTE => Some(Val::Int(view.span(writes, loc).0 as i64)),
            S_EBYTE => Some(Val::Int(view.span(writes, loc).1 as i64)),
            S_ID => Some(Val::Int(loc.node as i64)),
            S_REF => pair_val(view, loc.tree, loc.node),
            S_TREE => Some(Val::Str(view.item_name_sym(loc.tree))),
            S_SPAN => {
                let (s, e) = view.span(writes, loc);
                pair_val(view, s, e)
            }
            S_SIB => {
                let tree = view.tree(writes, loc.tree);
                let p = tree.parent(loc.node);
                (p != NONE).then(|| {
                    let n = tree
                        .kids(p)
                        .take_while(|&k| k != loc.node)
                        .filter(|&k| tree.is_named(k))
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

fn pair_val(view: &View<'_>, a: u32, b: u32) -> Option<Val> {
    let mut buf = [0u8; 24];
    let mut cur = std::io::Cursor::new(&mut buf[..]);
    let _ = write!(cur, "{a}:{b}");
    let len = cur.position() as usize;
    let text = std::str::from_utf8(&buf[..len]).ok()?;
    view.str_val(text)
}
