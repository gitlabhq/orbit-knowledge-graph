use std::borrow::Cow;
use std::cell::RefCell;

use regex::Regex;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::function;
use crate::intern::Symbols;
use crate::{Cursor, Cx, Function, Module, Val, Vals, one, yes};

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
        function!(Pure, $name, [$($arg),*], |c, a| edit(c, a, $f))
    };
}

macro_rules! on_node {
    ($name:literal, [$($arg:ident),*], $f:expr) => {
        function!(Pure, $name, [$($arg),*], |c, a| at(c, a, $f))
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
    on_text!("regex_replace", [one, one, one], regex_replace),
    on_text!("regex_loop", [one, one, one], regex_loop),
    function!(Pure, "regex_match", [one, one], |cx, a| {
        let o = opts(cx, a);
        match text(cx, a[0][0]) {
            Some(s) => yes(regex_match(s, &o)),
            None => Vals::new(),
        }
    }),
    on_text!("map", [one, set], map),
    function!(Pure, "map_prefix", [one, one, one], |cx, a| {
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
        mapped.map_or_else(Vals::new, |m| one(Val::Sym(cx.symbols().syms.intern(&m))))
    }),
    function!(Pure, "longest_first", [set], |cx, a| {
        let mut vals: Vec<(usize, Val)> = cx
            .each(&a[0])
            .map(|&v| (text(cx, v).map_or(0, str::len), v))
            .collect();
        vals.sort_by_key(|&(len, _)| std::cmp::Reverse(len));
        vals.into_iter().map(|(_, v)| v).collect()
    }),
    function!(Pure, "in", [set, set], |cx, a| {
        let texts: FxHashSet<u32> = cx.each(&a[1]).filter_map(|&v| cx.text(v)).collect();
        yes(cx
            .each(&a[0])
            .filter_map(|&v| cx.text(v))
            .any(|t| texts.contains(&t)))
    }),
    function!(Pure, "concat", [set, one, set], |cx, a| {
        let o = opts(cx, a);
        let first = |at: usize| {
            cx.each(&a[at])
                .find_map(|&v| text(cx, v).filter(|s| !s.is_empty()))
        };
        sym(o.symbols, &concat(first(0), o.lit(1), first(2)))
    }),
    function!(Pure, "ne", [set, set], |cx, a| {
        yes(a[0].first().and_then(|&v| text(cx, v)) != a[1].first().and_then(|&v| text(cx, v)))
    }),
    on_node!("field", [one, one], field),
    on_node!("tag", [one, one], tag),
    on_node!("kind_name", [one], kind_name),
    on_node!("position", [one, one], position),
];

const MAX_REGEX_LOOP_PASSES: usize = 64;

/// A text function's arguments, read as texts.
pub struct Opts<'s> {
    pub symbols: &'s Symbols,
    pub args: &'s [Vals],
}

impl<'s> Opts<'s> {
    pub fn lit(&self, at: usize) -> &'s str {
        self.args[at].first().map_or("", |&v| lit(self.symbols, v))
    }

    /// Unquoted numbers arrive as their own value in a `Sym`, not interned.
    pub fn num(&self, at: usize) -> usize {
        match self.args[at].first() {
            Some(&Val::Sym(n)) => n as usize,
            _ => 0,
        }
    }

    fn field(&self, at: usize) -> u16 {
        self.symbols.fields.lookup(self.lit(at)) as u16
    }

    fn key(&self, at: usize) -> u32 {
        self.symbols.syms.lookup(self.lit(at))
    }

    pub fn set(&self, at: usize) -> impl Iterator<Item = &'s str> + use<'s> {
        let symbols = self.symbols;
        self.args[at].iter().map(move |&v| lit(symbols, v))
    }
}

fn lit(symbols: &Symbols, v: Val) -> &str {
    match v {
        Val::Sym(s) => symbols.syms.resolve(s),
        Val::Kind(k) => symbols.kind_name(k),
        Val::Bool(true) => "true",
        Val::Bool(false) => "false",
        _ => "",
    }
}

/// The call's arguments with each node after the first read as its text,
/// since a text function's parameters are texts; copied only when needed.
fn params<'a, M: Module>(cx: &Cx<'_, '_, M>, a: &'a [Vals]) -> Cow<'a, [Vals]> {
    let node = |v: &Val| matches!(v, Val::Node(_) | Val::Type(_));
    if !a.iter().skip(1).any(|vals| cx.each(vals).any(node)) {
        return Cow::Borrowed(a);
    }
    let text = |v: Val| match node(&v) {
        true => cx.text(v).map_or(v, Val::Sym),
        false => v,
    };
    let rest = a[1..]
        .iter()
        .map(|vals| cx.each(vals).map(|&v| text(v)).collect());
    Cow::Owned(std::iter::once(a[0].clone()).chain(rest).collect())
}

fn opts<'t: 's, 's>(cx: &Cx<'_, 't, Text>, args: &'s [Vals]) -> Opts<'s> {
    Opts {
        symbols: cx.symbols(),
        args,
    }
}

fn text<'t, M: Module>(cx: &Cx<'_, 't, M>, v: Val) -> Option<&'t str> {
    let symbols = cx.symbols();
    match v {
        Val::Node(_) | Val::Type(_) => Some(cx.text(v).map_or("", |s| symbols.syms.resolve(s))),
        Val::Opaque => None,
        v => Some(lit(symbols, v)),
    }
}

fn sym(symbols: &Symbols, s: &str) -> Vals {
    match s.is_empty() {
        true => Vals::new(),
        false => one(Val::Sym(symbols.syms.intern(s))),
    }
}

/// An edit of a text under its call's arguments.
pub type Edit = for<'s> fn(&'s str, &Opts<'s>) -> Cow<'s, str>;

/// The call's first argument as text, edited by `f`; nothing for no text.
pub fn edit<M: Module>(cx: &Cx<'_, '_, M>, a: &[Vals], f: Edit) -> Vals {
    let symbols = cx.symbols();
    let args = params(cx, a);
    let o = Opts {
        symbols,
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
    f: impl FnOnce(Cursor<'t>, &Opts) -> Option<Val>,
) -> Vals {
    let Some(loc) = a[0][0].loc() else {
        return Vals::new();
    };
    let args = params(cx, a);
    let o = Opts {
        symbols: cx.symbols(),
        args: &args,
    };
    match f(cx.jump(loc), &o) {
        Some(Val::Sym(0)) | None => Vals::new(),
        Some(v) => one(v),
    }
}

/// A shared instance keeps one warm matcher cache; a cloned Regex starts with an empty one.
fn regex(src: &str) -> Option<std::rc::Rc<Regex>> {
    thread_local! {
        static CACHE: RefCell<FxHashMap<Box<str>, Option<std::rc::Rc<Regex>>>> = RefCell::default();
    }
    CACHE.with_borrow_mut(|cache| {
        if let Some(re) = cache.get(src) {
            return re.clone();
        }
        let re = Regex::new(src).ok().map(std::rc::Rc::new);
        cache.insert(src.into(), re.clone());
        re
    })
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
    regex(o.lit(1)).map_or(s.into(), |re| {
        re.replace_all(s, o.lit(2)).into_owned().into()
    })
}

fn regex_loop<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    let Some(re) = regex(o.lit(1)) else {
        return s.into();
    };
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
    regex(o.lit(1)).is_some_and(|re| re.is_match(s))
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

fn field(c: Cursor<'_>, o: &Opts) -> Option<Val> {
    let field = o.field(1);
    let sym = |c: Cursor<'_>| c.tree().sym_of(c.index(), o.symbols);
    let found = c
        .children()
        .find(|k| k.node().field == field)
        .map_or(0, sym);
    Some(Val::Sym(if found != 0 { found } else { sym(c) }))
}

fn tag(c: Cursor<'_>, o: &Opts) -> Option<Val> {
    c.tag(o.key(1)).map(Val::Sym)
}

fn position(c: Cursor<'_>, o: &Opts) -> Option<Val> {
    let n = match o.lit(1) {
        "start_line" => c.start_row() + 1,
        "end_line" => c.end_row() + 1,
        "start_byte" => c.start(),
        "end_byte" => c.end(),
        "start_col" => c.start_col() + 1,
        "end_col" => c.end_col() + 1,
        "id" => c.index().get(),
        "sibling" => {
            let storage = c.tree();
            std::iter::successors(storage.previous_sibling(c.index()), |&id| {
                storage.previous_sibling(id)
            })
            .filter(|&id| storage.node(id).named)
            .count() as u32
        }
        "span" => return text_val(o, &format!("{}:{}", c.start(), c.end())),
        _ => return None,
    };
    number(o, n)
}

fn kind_name(c: Cursor<'_>, o: &Opts) -> Option<Val> {
    Some(Val::Sym(
        o.symbols.syms.intern(o.symbols.kind_name(c.node().kind)),
    ))
}

fn number(o: &Opts, n: u32) -> Option<Val> {
    text_val(o, &n.to_string())
}

fn text_val(o: &Opts, s: &str) -> Option<Val> {
    Some(Val::Sym(o.symbols.syms.intern(s)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree::{Node, Tree};

    fn args(symbols: &Symbols, lits: &[&str]) -> Vec<Vals> {
        std::iter::once(Vals::new())
            .chain(lits.iter().map(|l| one(Val::Sym(symbols.syms.intern(l)))))
            .collect()
    }

    fn run(f: Edit, s: &str, lits: &[&str]) -> String {
        let symbols = Symbols::default();
        let args = args(&symbols, lits);
        f(
            s,
            &Opts {
                symbols: &symbols,
                args: &args,
            },
        )
        .into_owned()
    }

    #[test]
    fn affixes_and_splits() {
        assert_eq!(run(strip, "::A::B", &["::"]), "A::B");
        assert_eq!(run(strip, "A", &["::"]), "A");
        assert_eq!(run(strip_suffix, "List<T>", &[">"]), "List<T");
        assert_eq!(run(split_last, "a.b.c", &["."]), "c");
        assert_eq!(run(split_first, "a.b.c", &["."]), "a");
        assert_eq!(run(split_last, "abc", &["."]), "abc");
        assert_eq!(run(replace, "a::b::c", &["::", "/"]), "a/b/c");
        assert_eq!(run(prepend, "x", &["./"]), "./x");
        assert_eq!(run(lowercase, "AbC", &[]), "abc");
    }

    #[test]
    fn regexes() {
        assert_eq!(
            run(regex_replace, "FooBar", &["([a-z0-9])([A-Z])", "${1}_${2}"]),
            "Foo_Bar"
        );
        assert_eq!(run(regex_loop, "a/b/../../c", &["[^/.]+/\\.\\./", ""]), "c");
        assert_eq!(
            run(regex_replace, "abc", &["(", "x"]),
            "abc",
            "a bad regex edits nothing"
        );
        let symbols = Symbols::default();
        let a = args(&symbols, &["^a.c$"]);
        let o = Opts {
            symbols: &symbols,
            args: &a,
        };
        assert!(regex_match("abc", &o));
        assert!(!regex_match("abd", &o));
    }

    #[test]
    fn lookups() {
        let symbols = Symbols::default();
        let pairs: Vals = ["rb:ruby", "+=:add_assign"]
            .iter()
            .map(|n| Val::Sym(symbols.syms.intern(n)))
            .collect();
        let a = vec![Vals::new(), pairs];
        let o = Opts {
            symbols: &symbols,
            args: &a,
        };
        assert_eq!(map("+=", &o), "add_assign");
        assert_eq!(map("py", &o), "py");
        assert_eq!(concat(Some("a"), "::", Some("b")), "a::b");
        assert_eq!(concat(None, "::", Some("b")), "b");
        assert_eq!(concat(None, "::", None), "");
    }

    fn node(
        tree: &mut Tree<crate::tree::Building>,
        symbols: &Symbols,
        parent: crate::Id<Node>,
        kind: &str,
        field: &str,
        text: &str,
    ) -> crate::Id<Node> {
        let n = Node {
            kind: symbols.intern_kind(kind),
            field: if field.is_empty() {
                0
            } else {
                symbols.intern_field(field)
            },
            sym: if text.is_empty() {
                0
            } else {
                symbols.syms.intern(text)
            },
            named: true,
            ..Default::default()
        };
        tree.append(parent, n)
    }

    #[test]
    fn node_functions() {
        let symbols = Symbols::default();
        let mut tree = Tree::new(Node {
            kind: symbols.intern_kind("file"),
            sym: symbols.syms.intern("root"),
            named: true,
            ..Default::default()
        });
        let root = tree.root;
        let class = node(&mut tree, &symbols, root, "class", "", "C");
        node(&mut tree, &symbols, class, "name", "", "Klass");
        let body = node(&mut tree, &symbols, class, "body", "body", "B");
        node(&mut tree, &symbols, body, "punct", "", "");
        let target = node(&mut tree, &symbols, body, "method", "", "m");
        let path = node(&mut tree, &symbols, target, "path", "path", "p");
        node(&mut tree, &symbols, path, "leaf", "", "L");
        let fqn = symbols.syms.intern("fqn");
        tree.set_tag(class, fqn, symbols.syms.intern("pkg.C"));
        tree.set_tag(target, fqn, symbols.syms.intern("pkg.C.m"));
        let c = tree.cursor(target);
        let text = |v: Option<Val>| match v {
            Some(Val::Sym(s)) => symbols.syms.resolve(s).to_string(),
            other => format!("{other:?}"),
        };
        let call = |f: fn(Cursor<'_>, &Opts) -> Option<Val>, lits: &[&str]| {
            let a = args(&symbols, lits);
            text(f(
                c,
                &Opts {
                    symbols: &symbols,
                    args: &a,
                },
            ))
        };
        assert_eq!(call(field, &["path"]), "p");
        assert_eq!(call(field, &["other"]), "m");
        assert_eq!(call(tag, &["fqn"]), "pkg.C.m");
        assert_eq!(call(kind_name, &[]), "method");
    }
}
