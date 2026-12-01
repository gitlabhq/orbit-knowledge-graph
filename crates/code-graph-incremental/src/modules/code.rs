//! Text functions that know code: qualified names and source paths.

use std::borrow::Cow;

use rule_engine::modules::text::{Opts, edit};
use rule_engine::{Function, Module, function};

pub struct Code;

impl Module for Code {
    const NAME: &'static str = "code";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

static FUNCTIONS: &[Function<Code>] = &[
    function!(Pure, "keep_last", [one, one, one, one], |c, a| edit(
        c, a, keep_last
    )),
    function!(Pure, "stem", [one], |c, a| edit(c, a, stem)),
    function!(Pure, "collapse_index", [one, set], |c, a| edit(
        c,
        a,
        collapse_index
    )),
];

fn keep_last<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    let (sep, segments, bytes) = (o.lit(1), o.num(2), o.num(3));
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

fn stem<'s>(s: &'s str, _: &Opts<'s>) -> Cow<'s, str> {
    let path = std::path::Path::new(s);
    path.with_extension("")
        .to_string_lossy()
        .into_owned()
        .into()
}

fn collapse_index<'s>(s: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    for name in o.set(1) {
        if let Some(dir) = s.strip_suffix(name).and_then(|p| p.strip_suffix('/')) {
            return dir.into();
        }
        if s == name {
            return "".into();
        }
    }
    s.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rule_engine::intern::Symbols;
    use rule_engine::{Val, Vals, one};

    fn opts<'s>(lang: &'s Symbols, args: &'s [Vals]) -> Opts<'s> {
        Opts {
            symbols: lang,
            args,
        }
    }

    #[test]
    fn names_and_paths() {
        let lang = Symbols::default();
        let sep = one(Val::Sym(lang.syms.intern("::")));
        let a = [Vals::new(), sep, one(Val::Sym(2)), one(Val::Sym(8))];
        assert_eq!(keep_last("a::b::c::d", &opts(&lang, &a)), "c::d");
        assert_eq!(keep_last("a::b::cccccccc", &opts(&lang, &a)), "cccccccc");
        assert_eq!(stem("pkg/mod.py", &opts(&lang, &[])), "pkg/mod");
        let names: Vals = ["__init__", "index"]
            .iter()
            .map(|n| Val::Sym(lang.syms.intern(n)))
            .collect();
        let a = [Vals::new(), names];
        assert_eq!(collapse_index("pkg/__init__", &opts(&lang, &a)), "pkg");
        assert_eq!(collapse_index("index", &opts(&lang, &a)), "");
        assert_eq!(collapse_index("pkg/mod", &opts(&lang, &a)), "pkg/mod");
    }
}
