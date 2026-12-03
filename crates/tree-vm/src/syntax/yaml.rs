use std::sync::Arc;

use serde_saphyr::granit_parser::{Event, Marker, Parser, ScalarStyle};

use crate::base::error::{Error, Origin};
use crate::base::id::Id;
use crate::syntax::parse::{self, Parsed, Rule};
use crate::tree::{Building, Node, NodeSpec, Tree};

type R<T> = Result<T, Error>;

pub(crate) const KINDS: [&str; 7] = [
    "yaml_map",
    "yaml_entry",
    "yaml_seq",
    "yaml_str",
    "yaml_bool",
    "yaml_num",
    "yaml_null",
];
pub(crate) const MAP: u16 = 1;
pub(crate) const ENTRY: u16 = 2;
pub(crate) const SEQ: u16 = 3;
pub(crate) const STR: u16 = 4;
pub(crate) const BOOL: u16 = 5;
pub(crate) const NUM: u16 = 6;
pub(crate) const NULL: u16 = 7;

fn at(m: &Marker) -> u32 {
    m.byte_offset().unwrap_or(m.index()) as u32
}

pub(crate) fn load(label: &str, file: &str) -> R<Tree<Building>> {
    let mut tree: Option<Tree<Building>> = None;
    let (mut text, mut stack) = (String::new(), Vec::<(Id<NodeSpec>, bool)>::new());
    for event in Parser::new_from_str(file) {
        let (event, span) = event.map_err(|e| {
            Error::new("yaml", format!("yaml: {e}")).at(file, at(e.marker()) as usize)
        })?;
        let start = text.len() as u32;
        let (kind, style, opens) = match event {
            Event::Scalar(value, style, ..) => {
                text.push_str(&value);
                let kind = match (style, &*value) {
                    (ScalarStyle::Plain, "true" | "false") => BOOL,
                    (ScalarStyle::Plain, "" | "~" | "null") => NULL,
                    (ScalarStyle::Plain, v) if number(v) => NUM,
                    _ => STR,
                };
                (kind, style as u32, false)
            }
            Event::SequenceStart(..) => (SEQ, 0, true),
            Event::MappingStart(..) => (MAP, 0, true),
            Event::SequenceEnd | Event::MappingEnd => {
                stack.pop();
                if let Some(top) = stack.last_mut().filter(|t| t.1) {
                    top.0 = tree.as_ref().and_then(|t| t.parent(top.0)).unwrap_or(top.0);
                }
                continue;
            }
            _ => continue,
        };
        let mut spec = NodeSpec {
            kind,
            start,
            end: text.len() as u32,
            start_row: at(&span.start),
            start_col: style,
            named: true,
            ..Default::default()
        };
        let Some(tree) = tree.as_mut() else {
            let made = Tree::for_source(64, spec, label, "");
            stack.extend(opens.then_some((made.root, kind == MAP)));
            tree = Some(made);
            continue;
        };
        let id = match stack.last_mut() {
            Some((parent, true)) if tree.node(*parent).kind == MAP => {
                spec.kind = ENTRY;
                let entry = tree.append(*parent, spec);
                *parent = entry;
                continue;
            }
            Some((entry, true)) => {
                let id = tree.append(*entry, spec);
                if !opens {
                    *entry = tree.parent(*entry).expect("an entry sits in a mapping");
                }
                id
            }
            Some((parent, false)) => tree.append(*parent, spec),
            None => continue,
        };
        if opens {
            stack.push((id, kind == MAP));
        }
    }
    let mut tree = tree.unwrap_or_else(|| {
        let null = NodeSpec {
            kind: NULL,
            named: true,
            ..Default::default()
        };
        Tree::for_source(1, null, label, "")
    });
    tree.source = Arc::from(text);
    tree.origin = Some(Arc::new(Origin {
        file: Arc::from(file),
        segments: Vec::new(),
        exact: false,
    }));
    Ok(tree)
}

fn number(v: &str) -> bool {
    let digits = v.trim_start_matches(['-', '+']).trim_start_matches('.');
    digits.starts_with(|c: char| c.is_ascii_digit()) && v.parse::<f64>().is_ok()
}

pub(crate) fn text(n: Node<'_>) -> &str {
    parse::text(n)
}

pub(crate) fn str(n: Node<'_>) -> Option<&str> {
    n.is(STR).then(|| text(n))
}

pub(crate) fn entries(n: Node<'_>) -> impl Iterator<Item = (&str, Node<'_>)> {
    (n.children().filter(move |_| n.is(MAP))).map(|e| (text(e), parse::first(e)))
}

pub(crate) fn get<'a>(n: Node<'a>, key: &str) -> Option<Node<'a>> {
    entries(n).filter(|(k, _)| *k == key).last().map(|(_, v)| v)
}

pub(crate) fn strs(n: Option<Node<'_>>) -> Vec<&str> {
    n.into_iter()
        .flat_map(|n| n.children())
        .filter_map(str)
        .collect()
}

pub(crate) fn flag(n: Node<'_>, key: &str) -> bool {
    get(n, key).is_some_and(|v| v.is(BOOL) && text(v) == "true")
}

fn file(n: Node<'_>) -> &str {
    n.tree().origin.as_deref().map_or("", |o| &o.file)
}

pub(crate) fn fail(n: Node<'_>, code: &'static str, why: impl std::fmt::Display) -> Error {
    Error::new(code, why.to_string()).at(file(n), n.start_row() as usize)
}

pub(crate) fn locate(n: Node<'_>) -> impl Fn(Error) -> Error + '_ {
    move |e| match e.span {
        Some(_) => e,
        None => e.at(file(n), n.start_row() as usize),
    }
}

fn origin(n: Node<'_>) -> Option<Arc<Origin>> {
    let file = n.tree().origin.as_ref()?.file.clone();
    let (content, start) = (text(n), n.start_row() as usize);
    let block = n.start_col() >= ScalarStyle::Literal as u32;
    let quoted = matches!(file.as_bytes().get(start), Some(b'\'' | b'"'));
    let line_start = |at: usize| file[..at.min(file.len())].rfind('\n').map_or(0, |i| i + 1);
    let mut raw = start + usize::from(quoted);
    if block && matches!(file.as_bytes().get(start), Some(b'|' | b'>')) {
        raw = file[start..]
            .find('\n')
            .map_or(file.len(), |nl| start + nl + 1);
        raw += file[raw..].len() - file[raw..].trim_start_matches(' ').len();
    }
    let indent = raw - line_start(raw);
    let (mut segments, mut exact, mut from) = (Vec::new(), true, 0);
    for (k, line) in content.split('\n').enumerate() {
        if k > 0 {
            match (block, file[raw.min(file.len())..].find('\n')) {
                (true, Some(nl)) => raw += nl + 1 + indent,
                _ => exact &= line.is_empty(),
            }
        }
        exact &= line.is_empty() || file.get(raw..).is_some_and(|f| f.starts_with(line));
        segments.push((from, raw));
        from += line.len() + 1;
    }
    if !exact {
        segments = vec![(0, start)];
    }
    Some(Arc::new(Origin {
        file,
        segments,
        exact,
    }))
}

pub(crate) fn rule(entry: Rule, what: &str, n: Node<'_>, src: &str) -> R<Parsed> {
    let at = src.as_ptr() as usize - text(n).as_ptr() as usize;
    let origin = origin(n).map(|o| Arc::new(o.shift(at)));
    parse::parse(entry, what, src, origin)
}

#[derive(Clone, Copy)]
enum Of {
    Any,
    Str,
    Strs,
    Names,
    Bool,
    Num,
    Map(&'static str),
    Seq(&'static str),
    Dict(&'static Of),
}

type Key = (&'static str, Of, Option<&'static str>, &'static str);

const MISSING: Option<&str> = Some("missing_key");
const BAD: &str = "bad_value";
const SECTION: &str = "section_not_mapping";

const SCHEMA: &[(&str, &[Key])] = &[
    (
        "pipeline",
        &[
            ("layers", Of::Strs, MISSING, BAD),
            ("scopes", Of::Strs, MISSING, BAD),
            ("edges", Of::Strs, MISSING, BAD),
            ("edge_attributes", Of::Dict(&Of::Str), None, BAD),
            ("tree_sets", Of::Dict(&Of::Str), MISSING, BAD),
            ("kinds", Of::Strs, MISSING, BAD),
            ("modules", Of::Dict(&Of::Map("roles")), None, BAD),
            ("phases", Of::Seq("phase"), MISSING, BAD),
            ("groups", Of::Seq("group"), None, BAD),
            ("parse", Of::Map("budget"), None, BAD),
            ("failures", Of::Map("failures"), None, BAD),
            ("guards", Of::Str, None, BAD),
        ],
    ),
    (
        "roles",
        &[
            ("kinds", Of::Dict(&Of::Str), None, BAD),
            ("tags", Of::Dict(&Of::Str), None, BAD),
        ],
    ),
    (
        "phase",
        &[
            ("name", Of::Str, MISSING, BAD),
            ("walks", Of::Strs, MISSING, BAD),
            ("reads", Of::Strs, None, BAD),
            ("order", Of::Str, None, BAD),
            ("until", Of::Str, None, BAD),
            ("builds", Of::Bool, None, BAD),
            ("define", Of::Dict(&Of::Str), None, BAD),
            ("budget", Of::Map("budget"), None, BAD),
        ],
    ),
    (
        "budget",
        &[
            ("label", Of::Str, None, BAD),
            ("tree", Of::Str, None, BAD),
            ("scope", Of::Str, None, BAD),
            ("exhausted", Of::Map("exhausted"), None, BAD),
        ],
    ),
    ("exhausted", &[("fail_input", Of::Str, MISSING, BAD)]),
    (
        "failures",
        &[
            ("unread", Of::Str, None, BAD),
            ("killed", Of::Dict(&Of::Str), None, BAD),
            ("other", Of::Str, None, BAD),
        ],
    ),
    (
        "group",
        &[
            ("name", Of::Str, MISSING, BAD),
            ("phases", Of::Strs, MISSING, BAD),
            ("until", Of::Str, MISSING, BAD),
            ("max_passes", Of::Num, None, BAD),
        ],
    ),
    (
        "module",
        &[
            (
                "module",
                Of::Map("head"),
                Some("bad_module_head"),
                "bad_module_head",
            ),
            ("data", Of::Dict(&Of::Any), None, SECTION),
            ("shapes", Of::Dict(&Of::Any), None, SECTION),
            ("fragments", Of::Dict(&Of::Any), None, SECTION),
            ("define", Of::Dict(&Of::Any), None, SECTION),
            ("stages", Of::Dict(&Of::Any), None, SECTION),
            ("rows", Of::Dict(&Of::Strs), None, "bad_rows"),
        ],
    ),
    (
        "head",
        &[
            ("name", Of::Str, Some("bad_module_name"), "bad_module_name"),
            ("layer", Of::Str, Some("bad_module_name"), "bad_module_name"),
            ("applies", Of::Any, None, "bad_applies"),
            ("imports", Of::Strs, None, "bad_imports"),
            ("files", Of::Any, None, BAD),
        ],
    ),
    (
        "applies",
        &[
            ("scope", Of::Names, Some("bad_applies"), "bad_applies"),
            ("when", Of::Names, None, "bad_guard"),
        ],
    ),
    (
        "stage",
        &[
            (
                "stage",
                Of::Str,
                Some("stage_needs_name"),
                "stage_needs_name",
            ),
            ("repeat", Of::Bool, None, BAD),
            ("mounted", Of::Bool, None, BAD),
            ("override", Of::Bool, None, BAD),
            ("before", Of::Str, None, "bad_stage_ref"),
            ("after", Of::Str, None, "bad_stage_ref"),
            ("rewrite", Of::Any, None, BAD),
        ],
    ),
    (
        "use",
        &[(
            "use",
            Of::Str,
            Some("use_names_fragment"),
            "use_names_fragment",
        )],
    ),
    (
        "body",
        &[
            ("body", Of::Any, Some("bad_define"), "bad_define"),
            ("cache", Of::Any, None, "bad_cache"),
            ("keep", Of::Str, None, "bad_keep"),
        ],
    ),
];

pub(crate) fn check(n: Node<'_>, shape: &str) -> R<()> {
    let keys = (SCHEMA.iter())
        .find(|(name, _)| *name == shape)
        .map_or(&[][..], |(_, keys)| keys);
    if !n.is(MAP) {
        return Err(fail(n, BAD, format!("{shape}: expected a mapping")));
    }
    for e in n.children() {
        let key = text(e);
        let Some(&(_, of, _, bad)) = keys.iter().find(|k| k.0 == key) else {
            return Err(fail(
                e,
                "unknown_key",
                format!("{shape}: unknown key {key}"),
            ));
        };
        is(parse::first(e), of, bad, key)?;
    }
    for &(key, _, missing, _) in keys {
        if let Some(code) = missing.filter(|_| get(n, key).is_none()) {
            return Err(fail(n, code, format!("{shape}: {key} is missing")));
        }
    }
    Ok(())
}

fn is(n: Node<'_>, of: Of, bad: &'static str, key: &str) -> R<()> {
    let all = |kind| n.children().all(|c| c.is(kind));
    let fits = match of {
        Of::Any => true,
        Of::Str => n.is(STR),
        Of::Bool => n.is(BOOL),
        Of::Num => n.is(NUM),
        Of::Strs => n.is(SEQ) && all(STR),
        Of::Names => n.is(STR) || (n.is(SEQ) && all(STR)),
        Of::Map(shape) if n.is(MAP) => return check(n, shape),
        Of::Seq(shape) if n.is(SEQ) => return n.children().try_for_each(|i| check(i, shape)),
        Of::Dict(each) if n.is(MAP) => {
            return entries(n).try_for_each(|(k, v)| is(v, *each, bad, k));
        }
        Of::Map(_) | Of::Seq(_) | Of::Dict(_) => false,
    };
    match fits {
        true => Ok(()),
        false => Err(fail(
            n,
            bad,
            format!("{key}: unexpected value {:?}", text(n)),
        )),
    }
}
