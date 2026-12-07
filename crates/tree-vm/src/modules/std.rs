use std::borrow::Cow;
use std::cmp::Ordering;

use regex::Regex;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::res::{Of, WHOLE};
use crate::function;
use crate::program::host::{Arg, SETS, Static, Step, UNDER};
use crate::tree::Node;
use crate::tree::symbols::Symbols;
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{split, tree_id};
use crate::vm::cx::{Cx, Function, Module};

pub struct Std;

impl Module for Std {
    const NAME: &'static str = "std";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

type C<'r, 't> = Cx<'r, 't, Std>;

macro_rules! on_text {
    ($name:literal, [$($arg:ident),*], $f:ident) => {
        function!(reads [tree], writes [], $name, [$($arg),*], |c, a| edit(c, a, $f))
    };
}

static FUNCTIONS: &[Function<Std>] = &[
    on_text!("regex_loop", [one, regex, one], regex_loop),
    function!(reads [tree], writes [], "text", [set, opt, choice(OPS)], transform),
    function!(reads [tree], writes [], "attr", [set, choice(ATTRS)], |cx, a| {
        let statics = cx.statics();
        let attr = match (statics[1], statics.get(2)) {
            (_, Some(&Static::Word(tag))) => Attr::Tag(tag),
            (Static::Choice(at), _) => Attr::named(ATTRS[usize::from(at)].0).expect("an attribute"),
            _ => unreachable!("an attribute choice"),
        };
        let symbols = cx.vm.symbols();
        (cx.each(&a[0]))
            .filter_map(|v| v.loc())
            .filter_map(|at| attr.of(cx.jump(at), symbols))
            .collect::<Distinct>()
            .into_vals()
    }),
    function!(reads [], writes [], "union", [set, rest], |_, a| {
        a.iter().flatten().copied().collect::<Distinct>().into_vals()
    }),
    function!(reads [tree], writes [], "intersect", [set, members, rest], |cx, a| {
        let mut out = a[0].clone();
        for at in 1..a.len() {
            out = keep(cx, out, at, true);
        }
        out.into_iter().collect::<Distinct>().into_vals()
    }),
    function!(reads [tree], writes [], "difference", [set, members], |cx, a| {
        let out = keep(cx, a[0].clone(), 1, false);
        out.into_iter().collect::<Distinct>().into_vals()
    }),
    function!(reads [], writes [], "map", [set, lambda], |cx, a| {
        let mut out = Distinct::default();
        for &v in &a[0] {
            if !cx.tick() {
                return Vals::new();
            }
            out.extend(cx.apply(1, v.one()));
        }
        out.into_vals()
    }),
    function!(reads [], writes [], "first", [lazy, rest], |cx, a| {
        for at in 0..a.len() {
            let got = cx.apply(at, Vals::new());
            if !got.is_empty() {
                return got;
            }
        }
        Vals::new()
    }),
    function!(reads [], writes [], "find", [set, lambda], |cx, a| {
        for &v in &a[0] {
            if cx.killed() {
                return Vals::new();
            }
            let got = cx.apply(1, v.one());
            if !got.is_empty() {
                return got;
            }
        }
        Vals::new()
    }),
    function!(reads [], writes [], "group", [set, lambda, lambda], group),
    function!(reads [], writes [], "only", [set], |_, a| match a[0].len() {
        1 => a[0].clone(),
        _ => Vals::new(),
    }),
    function!(reads [], writes [], "count", [set], |_, a| {
        Val::Int(a[0].len() as u32).one()
    }),
    function!(reads [], writes [], "min_by", [set, lambda], |cx, a| best(cx, a, Ordering::Less)),
    function!(reads [], writes [], "max_by", [set, lambda], |cx, a| best(cx, a, Ordering::Greater)),
    function!(reads [tree, caller], writes [], "reach", [region, step, opt, lambda, number, pattern, by], reach),
];

fn matches(cx: &mut C<'_, '_>, set: &Vals, ix: u32, keep: bool) -> Vals {
    let mut out = Distinct::default();
    for &v in set {
        let Some(at) = v.loc() else { continue };
        if !cx.tick() {
            return Vals::new();
        }
        if cx.fits(ix, at) == keep {
            out.push(v);
        }
    }
    out.into_vals()
}

fn lookup(
    cx: &mut C<'_, '_>,
    region: u32,
    ix: u32,
    from: &[Loc],
    keys: &[u32],
    stop: Option<u32>,
) -> Vals {
    let mut out = Distinct::default();
    if let Some(set) = region.checked_sub(SETS) {
        for &key in keys {
            let Some(found) = cx.indexed(Of::Set(set), ix, WHOLE, key) else {
                return Vals::new();
            };
            for &at in cx.each(&found) {
                if cx.sees(at) {
                    out.push(Val::Node(at));
                }
            }
        }
        return out.into_vals();
    }
    let whole = region == UNDER;
    for &at in from {
        let s = split(at.ti).0;
        let anchor = if whole { WHOLE } else { at };
        let root = at.ti == tree_id(s, 0) && at.node == Id::new(0);
        for &key in keys {
            let Some(found) = cx.indexed(Of::Slot(s), ix, anchor, key) else {
                return out.into_vals();
            };
            for &loc in cx.each(&found) {
                let between: Vals = (cx.jump(loc).ancestors())
                    .map(Loc::from)
                    .take_while(|&a| a != at)
                    .map(Val::Node)
                    .collect();
                let under = !whole || root || between.len() < cx.jump(loc).ancestors().count();
                let open = stop.is_none_or(|ix| matches(cx, &between, ix, true).is_empty());
                if under && open {
                    out.push(Val::Node(loc));
                }
            }
        }
    }
    out.into_vals()
}

fn keep(cx: &mut C<'_, '_>, mut set: Vals, at: usize, inside: bool) -> Vals {
    if let Static::Pattern(ix) = cx.statics()[at] {
        return matches(cx, &set, ix, inside);
    }
    if set.is_empty() {
        return set;
    }
    let of: FxHashSet<Val> = cx.apply(at, Vals::new()).into_iter().collect();
    set.retain(|v| of.contains(v) == inside);
    set
}

fn group(cx: &mut C<'_, '_>, a: &[Vals]) -> Vals {
    let mut at: FxHashMap<u32, usize> = FxHashMap::default();
    let mut groups: Vec<Distinct> = Vec::new();
    for &v in &a[0] {
        if !cx.tick() {
            return Vals::new();
        }
        for k in cx.apply(1, v.one()) {
            let Some(k) = cx.vm.text(k) else { continue };
            let n = *at.entry(k).or_insert_with(|| {
                groups.push(Distinct::default());
                groups.len() - 1
            });
            groups[n].push(v);
        }
    }
    let mut out = Distinct::default();
    for group in groups {
        out.extend(cx.apply(2, group.into_vals()));
    }
    out.into_vals()
}

fn best(cx: &mut C<'_, '_>, a: &[Vals], want: Ordering) -> Vals {
    let mut best: Option<(Val, Option<Val>)> = None;
    for &m in &a[0] {
        let by = cx.apply(1, m.one()).first().copied();
        if best.is_none_or(|(_, b)| order(cx.vm, by, b) == want) {
            best = Some((m, by));
        }
    }
    best.map(|(m, _)| m).into_iter().collect()
}

fn order(vm: &crate::vm::Vm<'_>, a: Option<Val>, b: Option<Val>) -> Ordering {
    let names = &vm.symbols().syms;
    let name = |v| vm.text(v).map_or("", |s| names.name(s));
    match (a, b) {
        (Some(Val::Int(a)), Some(Val::Int(b))) => a.cmp(&b),
        (Some(a), Some(b)) => name(a).cmp(name(b)),
        (a, b) => b.is_none().cmp(&a.is_none()).reverse(),
    }
}

fn reach(cx: &mut C<'_, '_>, a: &[Vals]) -> Vals {
    let statics = cx.statics();
    let Static::Step(step) = statics[1] else {
        unreachable!("a step argument")
    };
    let depth = match statics[3] {
        Static::Number(d) => Some(d),
        _ => None,
    };
    let stop = match statics[4] {
        Static::Pattern(ix) => Some(ix),
        _ => None,
    };
    let by = match statics[5] {
        Static::By(slot) => Some(slot),
        _ => None,
    };
    let mut keys: Vec<u32> = a[5].iter().filter_map(|&k| cx.vm.text(k)).collect();
    if let Step::Index(ix) = step {
        let region = match statics[0] {
            Static::Set(set) => SETS + set.get(),
            _ => u32::from(depth != Some(1)),
        };
        if by.is_none() {
            keys = vec![cx.vm.symbols().syms.intern("")];
        }
        let from: Vec<Loc> = a[0].iter().filter_map(|v| v.loc()).collect();
        return lookup(cx, region, ix, &from, &keys, stop);
    }
    let by = by.flatten();
    let each = cx.given(2);
    let mut seen: FxHashSet<Val> = FxHashSet::default();
    let mut frontier: Vec<Loc> = a[0].iter().filter_map(|v| v.loc()).collect();
    let mut all = Distinct::default();
    let mut level = 0;
    while !frontier.is_empty() && depth.is_none_or(|d| level < d) {
        level += 1;
        let mut next = Vals::new();
        for at in std::mem::take(&mut frontier) {
            if !cx.tick() {
                next.clear();
                break;
            }
            walk(cx.vm, step, by, &keys, at, &mut |v| {
                if seen.insert(v) {
                    next.push(v);
                }
            });
        }
        frontier = match stop {
            None => next.iter().filter_map(|v| v.loc()).collect(),
            Some(ix) => (matches(cx, &next, ix, false).iter())
                .filter_map(|v| v.loc())
                .collect(),
        };
        match each {
            true if !next.is_empty() => {
                let found = cx.apply(2, next);
                if !found.is_empty() {
                    return found;
                }
            }
            true => {}
            false => all.extend(next),
        }
    }
    match each {
        true => Vals::new(),
        false => all.into_vals(),
    }
}

fn walk(
    vm: &mut crate::vm::Vm<'_>,
    step: Step,
    by: Option<usize>,
    keys: &[u32],
    at: Loc,
    out: &mut dyn FnMut(Val),
) {
    let node = |l: Loc| Val::Node(l);
    match (step, by) {
        (Step::Edge(kind, None), Some(slot)) => {
            for &k in keys {
                let found = vm.by_value(slot, kind, at, k);
                found
                    .iter()
                    .filter(|&&l| vm.sees(l))
                    .map(|&l| node(l))
                    .for_each(&mut *out);
            }
        }
        (Step::Edge(kind, key), _) => vm.follow(kind, key, at).map(node).for_each(out),
        (Step::Index(_), _) => unreachable!("an index step is a lookup"),
        (Step::Parent, _) => vm
            .cursor(at)
            .parent()
            .map(|c| node(c.into()))
            .into_iter()
            .for_each(out),
        (Step::Child, _) => vm
            .cursor(at)
            .children()
            .map(|c| node(c.into()))
            .for_each(out),
        (Step::Scope, _) => vm.scope(at).map(node).into_iter().for_each(out),
        (Step::Field(field), _) => (vm.cursor(at).children())
            .filter(|k| k.node().field == field)
            .map(|c| node(c.into()))
            .for_each(out),
    }
}

const OPS: &[(&str, &[Arg])] = &[
    ("lower", &[]),
    ("count", &[]),
    ("length", &[]),
    ("split", &[Arg::One]),
    ("strip", &[Arg::One]),
    ("join", &[Arg::One]),
    ("match", &[Arg::Regex]),
    ("regex", &[Arg::Regex, Arg::One]),
];

const ATTRS: &[(&str, &[Arg])] = &[
    ("kind", &[]),
    ("text", &[]),
    ("start_line", &[]),
    ("end_line", &[]),
    ("start_byte", &[]),
    ("end_byte", &[]),
    ("start_col", &[]),
    ("end_col", &[]),
    ("id", &[]),
    ("sibling", &[]),
    ("span", &[]),
    ("ref", &[]),
    ("tree", &[]),
    ("tag", &[Arg::Word]),
];

fn transform(cx: &mut C<'_, '_>, a: &[Vals]) -> Vals {
    let statics = cx.statics();
    let regexes = cx.regexes();
    let vm = &*cx.vm;
    let syms = &vm.symbols().syms;
    let intern = |s: &str| (!s.is_empty()).then(|| Val::Sym(syms.intern(s)));
    let texts: SmallVec<[u32; 2]> = a[0].iter().filter_map(|&v| vm.text(v)).collect();
    let arg = |at: usize| {
        (a[at].first())
            .and_then(|&v| vm.text(v))
            .map_or("", |s| syms.name(s))
    };
    let regex = |at: usize| match statics[at] {
        Static::Regex(re) => &regexes[re as usize],
        _ => unreachable!("a regex argument"),
    };
    let op = match statics[1] {
        Static::Choice(op) => Some(OPS[usize::from(op)].0),
        _ => None,
    };
    let out: Distinct = match op {
        None => texts.iter().map(|&s| Val::Sym(s)).collect(),
        Some("match") => {
            let re = regex(2);
            return (a[0].iter())
                .filter(|&&v| vm.text(v).is_some_and(|s| re.is_match(syms.name(s))))
                .copied()
                .collect();
        }
        Some("lower") => (texts.iter())
            .filter_map(|&s| intern(&syms.name(s).to_lowercase()))
            .collect(),
        Some("count") => return Val::Int(a[0].len() as u32).one(),
        Some("length") => (texts.iter())
            .map(|&s| Val::Int(syms.name(s).len() as u32))
            .collect(),
        Some("regex") => {
            let (re, with) = (regex(2), arg(3));
            (texts.iter())
                .filter_map(|&s| intern(&re.replace_all(syms.name(s), with)))
                .collect()
        }
        Some("split") => {
            let sep = arg(2);
            (texts.iter())
                .flat_map(|&s| {
                    syms.name(s)
                        .split(sep)
                        .filter_map(intern)
                        .collect::<Vec<_>>()
                })
                .collect()
        }
        Some("strip") => {
            let prefix = arg(2);
            (texts.iter())
                .filter_map(|&s| {
                    let s = syms.name(s);
                    intern(s.strip_prefix(prefix).unwrap_or(s))
                })
                .collect()
        }
        Some(_) => {
            let sep = arg(2);
            let parts: Vec<&str> = (texts.iter().map(|&s| syms.name(s)))
                .filter(|s| !s.is_empty())
                .collect();
            intern(&parts.join(sep)).into_iter().collect()
        }
    };
    out.into_vals()
}

const MAX_REGEX_LOOP_PASSES: usize = 64;

pub struct Opts<'s> {
    pub(crate) symbols: &'s Symbols,
    regexes: &'s [Regex],
    statics: &'s [Static],
    pub args: &'s [Vals],
}

impl<'s> Opts<'s> {
    pub fn new(vocab: crate::tree::symbols::Vocab<'s>, args: &'s [Vals]) -> Self {
        Opts {
            symbols: vocab.symbols,
            regexes: &[],
            statics: &[],
            args,
        }
    }

    pub fn lit(&self, at: usize) -> &'s str {
        self.args[at].first().map_or("", |&v| lit(self.symbols, v))
    }

    pub fn num(&self, at: usize) -> usize {
        match self.args[at].first() {
            Some(&Val::Int(n)) => n as usize,
            _ => 0,
        }
    }

    fn regex(&self, at: usize) -> &'s Regex {
        match self.statics[at] {
            Static::Regex(re) => &self.regexes[re as usize],
            _ => unreachable!("a regex argument"),
        }
    }

    pub fn set(&self, at: usize) -> impl Iterator<Item = &'s str> + use<'s> {
        let symbols = self.symbols;
        self.args[at].iter().map(move |&v| lit(symbols, v))
    }
}

fn lit(symbols: &Symbols, v: Val) -> &str {
    match v {
        Val::Sym(s) => symbols.syms.name(s),
        Val::Kind(k) => symbols.kinds.name(k),
        Val::Int(n) => symbols.syms.name(symbols.syms.intern(&n.to_string())),
        _ => "",
    }
}

fn params<'a, M: Module>(cx: &Cx<'_, '_, M>, a: &'a [Vals]) -> Cow<'a, [Vals]> {
    let node = |v: &Val| matches!(v, Val::Node(_) | Val::Type(_));
    if !a.iter().skip(1).any(|vals| cx.each(vals).any(node)) {
        return Cow::Borrowed(a);
    }
    let text = |v: Val| match node(&v) {
        true => cx.vm.text(v).map_or(v, Val::Sym),
        false => v,
    };
    let rest = a[1..]
        .iter()
        .map(|vals| cx.each(vals).map(|&v| text(v)).collect());
    Cow::Owned(std::iter::once(a[0].clone()).chain(rest).collect())
}

pub fn text<'t, M: Module>(cx: &Cx<'_, 't, M>, v: Val) -> Option<&'t str> {
    let symbols = cx.vm.symbols();
    match v {
        Val::Node(_) | Val::Type(_) => Some(cx.vm.text(v).map_or("", |s| symbols.syms.name(s))),
        Val::Opaque => None,
        v => Some(lit(symbols, v)),
    }
}

fn sym(symbols: &Symbols, s: &str) -> Vals {
    match s.is_empty() {
        true => Vals::new(),
        false => Val::one(Val::Sym(symbols.syms.intern(s))),
    }
}

pub fn edit<M: Module>(
    cx: &Cx<'_, '_, M>,
    a: &[Vals],
    f: impl for<'s> Fn(&'s str, &Opts<'s>) -> Cow<'s, str>,
) -> Vals {
    let symbols = cx.vm.symbols();
    let args = params(cx, a);
    let o = Opts {
        symbols,
        regexes: cx.regexes(),
        statics: cx.statics(),
        args: &args,
    };
    match text(cx, a[0][0]) {
        Some(s) if !s.is_empty() => sym(symbols, &f(s, &o)),
        _ => Vals::new(),
    }
}

fn regex_loop<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    let re = o.regex(1);
    let mut cur = Cow::Borrowed(s);
    for _ in 0..MAX_REGEX_LOOP_PASSES {
        let next = match re.replace_all(&cur, o.lit(2)) {
            Cow::Borrowed(_) => break,
            Cow::Owned(next) => next,
        };
        cur = Cow::Owned(next);
    }
    cur
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attr {
    Kind,
    Text,
    StartLine,
    EndLine,
    StartByte,
    EndByte,
    StartCol,
    EndCol,
    Id,
    Sibling,
    Span,
    Ref,
    Tree,
    Tag(u32),
}

impl Attr {
    pub(crate) fn named(name: &str) -> Option<Self> {
        Some(match name {
            "kind" => Attr::Kind,
            "text" => Attr::Text,
            "start_line" => Attr::StartLine,
            "end_line" => Attr::EndLine,
            "start_byte" => Attr::StartByte,
            "end_byte" => Attr::EndByte,
            "start_col" => Attr::StartCol,
            "end_col" => Attr::EndCol,
            "id" => Attr::Id,
            "sibling" => Attr::Sibling,
            "span" => Attr::Span,
            "ref" => Attr::Ref,
            "tree" => Attr::Tree,
            _ => return None,
        })
    }

    pub(crate) fn of(self, c: Node<'_>, symbols: &Symbols) -> Option<Val> {
        let sym = |s: &str| Some(Val::Sym(symbols.syms.intern(s)));
        let n = match self {
            Attr::Kind => return sym(symbols.kinds.name(c.node().kind)),
            Attr::Text => {
                return Some(c.tree().sym_of(c.index(), symbols))
                    .filter(|&s| s != 0)
                    .map(Val::Sym);
            }
            Attr::StartLine => c.start_row() + 1,
            Attr::EndLine => c.end_row() + 1,
            Attr::StartByte => c.start(),
            Attr::EndByte => c.end(),
            Attr::StartCol => c.start_col() + 1,
            Attr::EndCol => c.end_col() + 1,
            Attr::Id => c.index().get(),
            Attr::Sibling => {
                let storage = c.tree();
                std::iter::successors(storage.previous_sibling(c.index()), |&id| {
                    storage.previous_sibling(id)
                })
                .filter(|&id| storage.node(id).named)
                .count() as u32
            }
            Attr::Span => return sym(&format!("{}:{}", c.start(), c.end())),
            Attr::Ref => return sym(&format!("{}:{}", c.ti().get(), c.index().get())),
            Attr::Tree => return sym(c.name()),
            Attr::Tag(key) => return c.tag(key).map(Val::Sym),
        };
        Some(Val::Int(n))
    }
}
