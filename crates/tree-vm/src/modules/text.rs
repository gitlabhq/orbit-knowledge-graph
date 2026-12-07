use std::borrow::Cow;

use regex::Regex;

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

static FUNCTIONS: &[Function<Text>] = &[on_text!("regex_loop", [one, regex, one], regex_loop)];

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
            Some(&Val::Int(n)) => n as usize,
            _ => 0,
        }
    }

    fn regex(&self, at: usize) -> &'s Regex {
        &self.regexes[self.num(at)]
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
        regexes: &cx.vm.view.engine.image.runtime.regexes,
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
