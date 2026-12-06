use std::borrow::Cow;

use tree_vm::Function;
use tree_vm::Val;
use tree_vm::ext::{Loc, Module, Vals, function};
use tree_vm::stock::{Opts, edit, text};

pub struct Code;

impl Module for Code {
    const NAME: &'static str = "code";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

static FUNCTIONS: &[Function<Code>] = &[
    function!(reads [tree], writes [], cache off, "instances", [set], |_, a| {
        a[0].iter().filter(|v| matches!(v, Val::Type(_))).copied().collect()
    }),
    function!(reads [tree], writes [], cache off, "nodes", [set], |_, a| {
        a[0].iter().filter_map(|v| v.loc()).map(Val::Node).collect()
    }),
    function!(reads [tree], writes [], cache off, "aligned", [set, set], |c, a| {
        let counterparts: Vec<Loc> = a[0].iter().filter_map(|v| v.loc()).collect();
        let mut out = Vals::new();
        for at in a[1].iter().filter_map(|v| v.loc()) {
            let node = c.jump(at);
            let Some(parent) = node.parent() else {
                continue;
            };
            let ordinal = parent
                .children()
                .filter(|sibling| sibling.kind() == node.kind())
                .position(|sibling| Loc::from(sibling) == at);
            let found = ordinal.and_then(|n| counterparts.get(n)).map(|&l| Val::Node(l));
            if let Some(v) = found.filter(|v| !out.contains(v)) {
                out.push(v);
            }
        }
        out
    }),
    function!(reads [tree], writes [], cache on, "map_prefix", [one, one, one], |c, a| edit(c, a, map_prefix)),
    function!(reads [tree], writes [], cache on, "prefix_patterns", [one], |c, a| {
        let Some(path) = a[0].first().and_then(|&v| text(c, v)).map(str::to_owned) else {
            return Vals::new();
        };
        let vocab = c.vocab();
        let exact = std::iter::once(0)
            .chain(path.match_indices('/').map(|(at, _)| at))
            .chain(std::iter::once(path.len()))
            .map(|at| vocab.sym(&path[..at]));
        let star = path
            .char_indices()
            .map(|(at, _)| at)
            .chain(std::iter::once(path.len()))
            .map(|at| vocab.sym(&format!("{}*", &path[..at])));
        let keys: rustc_hash::FxHashSet<u32> = exact.chain(star).collect();
        keys.into_iter().map(Val::Sym).collect()
    }),
    function!(reads [tree], writes [], cache on, "longest_first", [set], |c, a| {
        let mut vals: Vec<(usize, Val)> = a[0]
            .iter()
            .map(|&v| (text(c, v).map_or(0, str::len), v))
            .collect();
        vals.sort_by_key(|&(len, _)| std::cmp::Reverse(len));
        vals.into_iter().map(|(_, v)| v).collect()
    }),
    function!(reads [tree], writes [], cache on, "keep_last", [one, one, one, one], |c, a| {
        let cut = std::cell::Cell::new(false);
        let kept = edit(c, a, |s, o| {
            let kept = keep_last(s, o);
            cut.set(kept.len() < s.len());
            kept
        });
        if cut.get() {
            c.cut("fqn", 1, 0);
        }
        kept
    }),
    function!(reads [tree], writes [], cache on, "stem", [one], |c, a| edit(c, a, stem)),
    function!(reads [tree], writes [], cache on, "grammar", [set], |c, a| {
        (a[0].iter().filter_map(|v| v.loc()))
            .map(|at| c.jump(at).grammar())
            .filter(|grammar| !grammar.is_empty())
            .map(|grammar| tree_vm::Val::Sym(c.vocab().sym(grammar)))
            .collect()
    }),
    function!(reads [tree], writes [], cache on, "collapse_index", [one, set], |c, a| edit(
        c,
        a,
        collapse_index
    )),
];

fn map_prefix<'s>(path: &'s str, o: &Opts<'s>) -> Cow<'s, str> {
    let (pattern, to) = (o.lit(1), o.lit(2));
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
    use tree_vm::Val;
    use tree_vm::ext::Vals;

    fn opts<'s>(lang: &'s tree_vm::Vocabulary, args: &'s [Vals]) -> Opts<'s> {
        Opts::new(lang.vocab(), args)
    }

    #[test]
    fn names_and_paths() {
        let lang = tree_vm::Vocabulary::default();
        let sep = Val::one(Val::Sym(lang.vocab().sym("::")));
        let a = [Vals::new(), sep, Val::Sym(2).one(), Val::Sym(8).one()];
        assert_eq!(keep_last("a::b::c::d", &opts(&lang, &a)), "c::d");
        assert_eq!(keep_last("a::b::cccccccc", &opts(&lang, &a)), "cccccccc");
        assert_eq!(stem("pkg/mod.py", &opts(&lang, &[])), "pkg/mod");
        let names: Vals = ["__init__", "index"]
            .iter()
            .map(|n| Val::Sym(lang.vocab().sym(n)))
            .collect();
        let a = [Vals::new(), names];
        assert_eq!(collapse_index("pkg/__init__", &opts(&lang, &a)), "pkg");
        assert_eq!(collapse_index("index", &opts(&lang, &a)), "");
        assert_eq!(collapse_index("pkg/mod", &opts(&lang, &a)), "pkg/mod");
    }
}
