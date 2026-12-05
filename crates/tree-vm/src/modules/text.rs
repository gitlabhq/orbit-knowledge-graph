use std::borrow::Cow;

use regex::Regex;
use rustc_hash::FxHashSet;

use crate::function;
use crate::tree::Node;
use crate::tree::symbols::Symbols;
use crate::tree::value::Val;
use crate::tree::value::Vals;
use crate::vm::cx::Cx;
use crate::vm::cx::Function;
use crate::vm::cx::Module;

pub struct Text;

impl Module for Text {
    const NAME: &'static str = "text";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

macro_rules! on_text {
    ($name:literal, [$($arg:ident),*], $f:ident) => {
        function!(reads [tree], writes [], cache on, $name, [$($arg),*], |c, a| edit(c, a, $f))
    };
}

macro_rules! on_node {
    ($name:literal, [$($arg:ident),*], $f:expr) => {
        function!(reads [tree], writes [], cache on, $name, [$($arg),*], |c, a| at(c, a, $f))
    };
}

static FUNCTIONS: &[Function<Text>] = &[
    on_text!("strip", [one, one], strip),
    on_text!("strip_suffix", [one, one], strip_suffix),
    on_text!("split_last", [one, one], split_last),
    on_text!("split_first", [one, one], split_first),
    on_text!("replace", [one, one, one], replace),
    on_text!("prepend", [one, one], prepend),
    on_text!("lowercase", [one], lowercase),
    on_text!("regex_replace", [one, regex, one], regex_replace),
    on_text!("regex_loop", [one, regex, one], regex_loop),
    function!(reads [tree], writes [], cache on, "regex_match", [one, regex], |cx, a| {
        let o = opts(cx, a);
        match text(cx, a[0][0]) {
            Some(s) => Val::yes(regex_match(s, &o)),
            None => Vals::new(),
        }
    }),
    on_text!("map", [one, set], map),
    function!(reads [tree], writes [], cache on, "map_prefix", [one, one, one], |cx, a| {
        let texts: Vec<String> = (0..3)
            .map(|i| {
                a[i].first()
                    .and_then(|&v| text(cx, v))
                    .unwrap_or("")
                    .to_owned()
            })
            .collect();
        let (path, pattern, to) = (&texts[0], &texts[1], &texts[2]);
        let mapped = match (pattern.strip_suffix('*'), to.strip_suffix('*')) {
            (Some(prefix), Some(target)) => path
                .strip_prefix(prefix)
                .map(|rest| format!("{target}{rest}")),
            _ => path
                .strip_prefix(pattern.as_str())
                .filter(|rest| rest.is_empty() || rest.starts_with('/'))
                .map(|rest| format!("{to}{rest}")),
        };
        mapped.map_or_else(Vals::new, |m| {
            Val::one(Val::Sym(cx.vm.symbols().syms.intern(&m)))
        })
    }),
    function!(reads [tree], writes [], cache on, "prefix_patterns", [one], |cx, a| {
        let Some(path) = a[0].first().and_then(|&v| text(cx, v)).map(str::to_owned) else {
            return Vals::new();
        };
        let syms = &cx.vm.symbols().syms;
        let exact = std::iter::once(0)
            .chain(path.match_indices('/').map(|(at, _)| at))
            .chain(std::iter::once(path.len()))
            .map(|at| syms.intern(&path[..at]));
        let star = path
            .char_indices()
            .map(|(at, _)| at)
            .chain(std::iter::once(path.len()))
            .map(|at| syms.intern(&format!("{}*", &path[..at])));
        let keys: FxHashSet<u32> = exact.chain(star).collect();
        keys.into_iter().map(Val::Sym).collect()
    }),
    function!(reads [tree], writes [], cache on, "longest_first", [set], |cx, a| {
        let mut vals: Vec<(usize, Val)> = cx
            .each(&a[0])
            .map(|&v| (text(cx, v).map_or(0, str::len), v))
            .collect();
        vals.sort_by_key(|&(len, _)| std::cmp::Reverse(len));
        vals.into_iter().map(|(_, v)| v).collect()
    }),
    function!(reads [tree], writes [], cache on, "earliest", [set], |cx, a| {
        cx.each(&a[0]).filter(|v| v.loc().is_some()).min_by_key(|v| v.loc()).map_or_else(Vals::new, |&v| v.one())
    }),
    function!(reads [tree], writes [], cache on, "in", [set, set], |cx, a| {
        let texts: FxHashSet<u32> = cx.each(&a[1]).filter_map(|&v| cx.vm.text(v)).collect();
        Val::yes(
            cx.each(&a[0])
                .filter_map(|&v| cx.vm.text(v))
                .any(|t| texts.contains(&t)),
        )
    }),
    function!(reads [tree], writes [], cache on, "concat", [set, one, set], |cx, a| {
        let o = opts(cx, a);
        let first = |at: usize| {
            cx.each(&a[at])
                .find_map(|&v| text(cx, v).filter(|s| !s.is_empty()))
        };
        sym(o.symbols, &concat(first(0), o.lit(1), first(2)))
    }),
    function!(reads [tree], writes [], cache on, "ne", [set, set], |cx, a| {
        Val::yes(a[0].first().and_then(|&v| text(cx, v)) != a[1].first().and_then(|&v| text(cx, v)))
    }),
    on_node!("field", [one, one], field),
    on_node!("tag", [one, one], tag),
    on_node!("kind_name", [one], kind_name),
    on_node!("position", [one, one], position),
];

const MAX_REGEX_LOOP_PASSES: usize = 64;

pub struct Opts<'s> {
    pub(crate) symbols: &'s Symbols,
    regexes: &'s [Regex],
    pub args: &'s [Vals],
}

impl<'s> Opts<'s> {
    pub fn new(vocab: crate::tree::symbols::Vocab<'s>, args: &'s [Vals]) -> Self {
        Opts {
            symbols: vocab.symbols,
            regexes: &[],
            args,
        }
    }

    pub fn lit(&self, at: usize) -> &'s str {
        self.args[at].first().map_or("", |&v| lit(self.symbols, v))
    }

    pub fn num(&self, at: usize) -> usize {
        match self.args[at].first() {
            Some(&Val::Sym(n)) => n as usize,
            _ => 0,
        }
    }

    fn regex(&self, at: usize) -> &'s Regex {
        &self.regexes[self.num(at)]
    }

    fn field(&self, at: usize) -> u16 {
        self.symbols.fields.get(self.lit(at))
    }

    fn key(&self, at: usize) -> u32 {
        self.symbols.syms.get(self.lit(at))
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
        Val::Bool(true) => "true",
        Val::Bool(false) => "false",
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

fn opts<'t: 's, 's>(cx: &Cx<'_, 't, Text>, args: &'s [Vals]) -> Opts<'s> {
    Opts {
        symbols: cx.vm.symbols(),
        regexes: &cx.vm.view.engine.image.runtime.regexes,
        args,
    }
}

fn text<'t, M: Module>(cx: &Cx<'_, 't, M>, v: Val) -> Option<&'t str> {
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
        regexes: &cx.vm.view.engine.image.runtime.regexes,
        args: &args,
    };
    match text(cx, a[0][0]) {
        Some(s) if !s.is_empty() => sym(symbols, &f(s, &o)),
        _ => Vals::new(),
    }
}

fn at<'t>(
    cx: &Cx<'_, 't, Text>,
    a: &[Vals],
    f: impl FnOnce(Node<'t>, &Opts) -> Option<Val>,
) -> Vals {
    let Some(loc) = a[0][0].loc() else {
        return Vals::new();
    };
    let args = params(cx, a);
    let o = Opts {
        symbols: cx.vm.symbols(),
        regexes: &cx.vm.view.engine.image.runtime.regexes,
        args: &args,
    };
    match f(cx.jump(loc), &o) {
        Some(Val::Sym(0)) | None => Vals::new(),
        Some(v) => v.one(),
    }
}

fn strip<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    s.strip_prefix(o.lit(1)).unwrap_or(s).into()
}

fn strip_suffix<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    s.strip_suffix(o.lit(1)).unwrap_or(s).into()
}

fn split_last<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    s.rsplit_once(o.lit(1)).map_or(s, |(_, r)| r).into()
}

fn split_first<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    s.split_once(o.lit(1)).map_or(s, |(l, _)| l).into()
}

fn replace<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    match s.contains(o.lit(1)) {
        true => s.replace(o.lit(1), o.lit(2)).into(),
        false => s.into(),
    }
}

fn prepend<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    format!("{}{s}", o.lit(1)).into()
}

fn lowercase<'s>(s: &'s str, _: &Opts<'s>) -> Cow<'s, str> {
    s.to_lowercase().into()
}

fn regex_replace<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    o.regex(1).replace_all(s, o.lit(2)).into_owned().into()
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

fn regex_match(s: &str, o: &Opts) -> bool {
    o.regex(1).is_match(s)
}

fn map<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    o.set(1)
        .filter_map(|pair| pair.split_once(':'))
        .find_map(|(from, to)| (from == s).then_some(to))
        .unwrap_or(s)
        .into()
}

fn concat(a: Option<&str>, sep: &str, b: Option<&str>) -> String {
    match (a, b) {
        (Some(a), Some(b)) => format!("{a}{sep}{b}"),
        (Some(x), None) | (None, Some(x)) => x.to_string(),
        (None, None) => String::new(),
    }
}

fn field(c: Node<'_>, o: &Opts) -> Option<Val> {
    let field = o.field(1);
    let sym = |c: Node<'_>| c.tree().sym_of(c.index(), o.symbols);
    let found = c
        .children()
        .find(|k| k.node().field == field)
        .map_or(0, sym);
    Some(Val::Sym(if found != 0 { found } else { sym(c) }))
}

fn tag(c: Node<'_>, o: &Opts) -> Option<Val> {
    c.tag(o.key(1)).map(Val::Sym)
}

fn position(c: Node<'_>, o: &Opts) -> Option<Val> {
    Attr::named(o.lit(1))
        .filter(|a| !matches!(a, Attr::Kind | Attr::Text))?
        .of(c, o.symbols)
}

fn kind_name(c: Node<'_>, o: &Opts) -> Option<Val> {
    Attr::Kind.of(c, o.symbols)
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
        };
        sym(&n.to_string())
    }
}
