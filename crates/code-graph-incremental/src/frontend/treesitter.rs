use std::ops::ControlFlow;

use crate::language::SupportLang;
use tree_vm::sentinel::{Cut, Kill, Killed};
use tree_vm::tree::Vocab;
use tree_vm::tree::{NodeSpec, TreeBuilder};

fn grammar(lang: SupportLang) -> tree_sitter::Language {
    match lang {
        SupportLang::Bash => tree_sitter_bash::LANGUAGE.into(),
        SupportLang::C => tree_sitter_c::LANGUAGE.into(),
        SupportLang::Dockerfile => tree_sitter_containerfile::LANGUAGE.into(),
        SupportLang::Cpp => tree_sitter_cpp::LANGUAGE.into(),
        SupportLang::CSharp => tree_sitter_c_sharp::LANGUAGE.into(),
        SupportLang::Elixir => tree_sitter_elixir::LANGUAGE.into(),
        SupportLang::Go => tree_sitter_go::LANGUAGE.into(),
        SupportLang::Hcl => tree_sitter_hcl::LANGUAGE.into(),
        SupportLang::Java => tree_sitter_java::LANGUAGE.into(),
        SupportLang::Kotlin => tree_sitter_kotlin::LANGUAGE.into(),
        SupportLang::Lua => tree_sitter_lua::LANGUAGE.into(),
        SupportLang::Php => tree_sitter_php::LANGUAGE_PHP.into(),
        SupportLang::Python => tree_sitter_python::LANGUAGE.into(),
        SupportLang::Ruby => tree_sitter_ruby::LANGUAGE.into(),
        SupportLang::Rust => tree_sitter_rust::LANGUAGE.into(),
        SupportLang::Scala => tree_sitter_scala::LANGUAGE.into(),
        SupportLang::Swift => tree_sitter_swift::LANGUAGE.into(),
        SupportLang::TypeScript => tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
        SupportLang::Tsx | SupportLang::JavaScript => tree_sitter_typescript::LANGUAGE_TSX.into(),
        SupportLang::Haskell => tree_sitter_haskell::LANGUAGE.into(),
        SupportLang::OCaml => tree_sitter_ocaml::LANGUAGE_OCAML.into(),
        SupportLang::Zig => tree_sitter_zig::LANGUAGE.into(),
        SupportLang::Markdown | SupportLang::Vue | SupportLang::GraphQl => {
            unreachable!("{lang:?} has a hand-written reader")
        }
    }
}

fn node(ts: tree_sitter::Node, kind: u16, field: u16, sym: u32) -> NodeSpec {
    let (sp, ep) = (ts.start_position(), ts.end_position());
    NodeSpec {
        kind,
        field,
        named: ts.is_named(),
        sym,
        start: ts.start_byte() as u32,
        end: ts.end_byte() as u32,
        start_row: sp.row as u32,
        start_col: sp.column as u32,
        end_row: ep.row as u32,
        end_col: ep.column as u32,
        ..Default::default()
    }
}

fn from_tree_sitter(
    source: &str,
    ts_tree: &tree_sitter::Tree,
    lang: Vocab<'_>,
    kind_map: &[u16],
    field_map: &[u16],
    label: &str,
    max_depth: usize,
) -> (TreeBuilder, Option<usize>) {
    let ts_root = ts_tree.root_node();
    let mut cursor = ts_root.walk();

    let kind = match ts_root.is_error() {
        true => lang.kind("__source_file"),
        false => kind_map
            .get(ts_root.kind_id() as usize)
            .copied()
            .unwrap_or(0),
    };
    let root_sym = if !label.is_empty() {
        lang.sym(label)
    } else if ts_root.is_named() {
        lang.sym(&source[ts_root.start_byte()..ts_root.end_byte()])
    } else {
        0
    };
    let mut tree = TreeBuilder::new(
        ts_root.descendant_count(),
        node(ts_root, kind, 0, root_sym),
        label,
        source,
    );

    let mut parent_stack = vec![(Some(tree.root()), ts_root.kind_id(), 1)];
    if !cursor.goto_first_child() {
        return (tree, None);
    }
    let (mut deepest, mut truncated) = (1, false);

    loop {
        let ts = cursor.node();
        let (parent, parent_kind, parent_depth) =
            *parent_stack.last().expect("root is pushed before the walk");
        let nid = parent.map(|parent| {
            let kind = kind_map.get(ts.kind_id() as usize).copied().unwrap_or(0);
            let field = cursor
                .field_id()
                .map_or(0, |f| field_map.get(f.get() as usize).copied().unwrap_or(0));
            tree.node(parent, node(ts, kind, field, 0))
        });

        let chained = ts.kind_id() == parent_kind && cursor.field_name() == Some("left");
        if cursor.goto_first_child() {
            let depth = parent_depth + usize::from(!chained);
            deepest = deepest.max(depth);
            let kept = max_depth == 0 || depth <= max_depth;
            truncated |= !kept;
            parent_stack.push((nid.filter(|_| kept), ts.kind_id(), depth));
            continue;
        }

        while !cursor.goto_next_sibling() {
            if !cursor.goto_parent() {
                return (tree, truncated.then_some(deepest));
            }
            parent_stack.pop();
        }
    }
}

struct TsCache {
    lang: Option<(SupportLang, u64)>,
    kinds: Vec<u16>,
    fields: Vec<u16>,
    parser: tree_sitter::Parser,
}

impl TsCache {
    fn ensure(&mut self, support_lang: SupportLang, lang: Vocab<'_>) {
        let key = (support_lang, lang.id());
        if self.lang == Some(key) {
            return;
        }
        let ts = grammar(support_lang);
        self.kinds = (0..ts.node_kind_count() as u16)
            .map(|id| ts.node_kind_for_id(id).map_or(0, |s| lang.kind(s)))
            .collect();
        self.fields = std::iter::once(0)
            .chain(
                (1..=ts.field_count() as u16)
                    .map(|id| ts.field_name_for_id(id).map_or(0, |s| lang.field(s))),
            )
            .collect();
        self.parser
            .set_language(&ts)
            .expect("compiled-in grammar matches the tree-sitter ABI");
        self.lang = Some(key);
    }
}

thread_local! {
    static CACHE: std::cell::RefCell<TsCache> = std::cell::RefCell::new(TsCache {
        lang: None, kinds: Vec::new(), fields: Vec::new(),
        parser: tree_sitter::Parser::new(),
    });
}

#[cfg(test)]
pub(crate) fn parse(
    source: &str,
    language: SupportLang,
    lang: Vocab<'_>,
    label: &str,
) -> Result<TreeBuilder, Killed> {
    let sentinel = tree_vm::sentinel::Limits::none();
    parse_with_sentinel(source, language, lang, label, &sentinel, 0).map(|(tree, _)| tree)
}

pub fn parse_with_sentinel(
    source: &str,
    support_lang: SupportLang,
    lang: Vocab<'_>,
    label: &str,
    sentinel: &dyn tree_vm::Meter,
    max_depth: usize,
) -> Result<(TreeBuilder, Option<Cut>), Killed> {
    sentinel.check()?;
    CACHE.with(|cache| {
        let mut c = cache.borrow_mut();
        c.ensure(support_lang, lang);
        c.parser.reset();
        let mut stopped = None;
        let mut guard = parse_guard();
        let mut progress = |state: &tree_sitter::ParseState| {
            let stop = match sentinel.step(1) {
                Ok(()) => match guard(state.current_byte_offset()) {
                    ControlFlow::Continue(()) => return ControlFlow::Continue(()),
                    ControlFlow::Break((reason, stop)) => Killed::new(reason, label, stop),
                },
                Err(error) => error,
            };
            stopped = Some(stop);
            ControlFlow::Break(())
        };
        let mut input =
            |offset: usize, _: tree_sitter::Point| source.as_bytes().get(offset..).unwrap_or(&[]);
        let options = tree_sitter::ParseOptions::new().progress_callback(&mut progress);
        let ts_tree = c
            .parser
            .parse_with_options(&mut input, None, Some(options))
            .ok_or_else(|| stopped.unwrap_or_else(|| Killed::new("parse", label, Kill::Failed)))?;
        sentinel.check()?;
        let (tree, depth) = from_tree_sitter(
            source, &ts_tree, lang, &c.kinds, &c.fields, label, max_depth,
        );
        sentinel.check()?;
        let cut = depth.map(|depth| Cut::new("depth", label, depth, max_depth));
        Ok((tree, cut))
    })
}

const MAX_STALL: usize = 100_000;
const PARSE_STACK_RESERVE: usize = 256 * 1024;

fn parse_guard() -> impl FnMut(usize) -> ControlFlow<(&'static str, Kill)> {
    let (mut last_offset, mut stalled) = (usize::MAX, 0);
    move |offset| {
        if let Some(left) = stacker::remaining_stack().filter(|&left| left < PARSE_STACK_RESERVE) {
            let reserve = PARSE_STACK_RESERVE;
            return ControlFlow::Break(("stack", Kill::Below { left, reserve }));
        }
        if offset != last_offset {
            (last_offset, stalled) = (offset, 0);
            return ControlFlow::Continue(());
        }
        stalled += 1;
        match stalled > MAX_STALL {
            true => ControlFlow::Break((
                "parse",
                Kill::Reached {
                    observed: stalled,
                    cap: MAX_STALL,
                },
            )),
            false => ControlFlow::Continue(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;

    #[test]
    fn a_parse_stops_after_too_many_steps_without_progress() {
        let mut guard = parse_guard();
        assert!(guard(0).is_continue());
        assert!((0..MAX_STALL).all(|_| guard(0).is_continue()));
        assert!(guard(0).is_break());
        assert!(guard(1).is_continue());
    }

    #[test]
    fn a_parse_near_the_end_of_the_stack_stops_as_a_stack_skip() {
        let source = "def f(x):\n    return x\n".repeat(2_000);
        let killed = std::thread::Builder::new()
            .stack_size(224 * 1024)
            .spawn(move || {
                parse(
                    &source,
                    SupportLang::Python,
                    Vocab::from(&tree_vm::tree::Symbols::default()),
                    "main.py",
                )
                .err()
            })
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert_eq!(killed.label, "stack");
        assert!(matches!(killed.kill, Kill::Below { left, reserve } if left < reserve));
    }

    #[test]
    fn a_tree_far_past_the_depth_limit_is_cut_in_linear_time() {
        let levels = 50_000;
        let source = format!("{}{}", "{\n".repeat(levels), "}\n".repeat(levels));
        let started = cpu_time::ThreadTime::now();
        let killed = parse_with_sentinel(
            &source,
            SupportLang::JavaScript,
            Vocab::from(&tree_vm::tree::Symbols::default()),
            "deep.js",
            &tree_vm::sentinel::Limits::none(),
            10,
        )
        .unwrap()
        .1
        .unwrap();
        assert!(killed.cap == 10 && killed.observed > levels);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_tree_cut_at_the_depth_limit_reports_its_real_depth() {
        let source = format!("x = {}1{}\n", "[".repeat(50), "]".repeat(50));
        let killed = parse_with_sentinel(
            &source,
            SupportLang::Python,
            Vocab::from(&tree_vm::tree::Symbols::default()),
            "deep.py",
            &tree_vm::sentinel::Limits::none(),
            10,
        )
        .unwrap()
        .1
        .unwrap();
        assert!(killed.cap == 10 && killed.observed > 50);
    }

    #[test]
    fn parsing_can_cancel_mid_file_and_reuse_the_parser() {
        let checks = Arc::new(AtomicUsize::new(0));
        let observed = checks.clone();
        let sentinel = tree_vm::sentinel::Limits::none()
            .per_input("parse", "")
            .for_input(&tree_vm::Config::UNLIMITED, "large.py")
            .cancel(Arc::new(move || {
                observed.fetch_add(1, Ordering::Relaxed) > 0
            }));
        let lang = tree_vm::tree::Symbols::default();
        let source = "def example():\n    return 42\n".repeat(20000);
        let error = parse_with_sentinel(
            &source,
            SupportLang::Python,
            Vocab::from(&lang),
            "large.py",
            &sentinel,
            0,
        )
        .err()
        .unwrap();
        assert_eq!(error.label, "parse");
        assert_eq!(error.kill, Kill::Cancelled);
        assert_eq!(error.to_string(), "parse cancelled");
        assert_eq!(error.path, "large.py");
        assert!(checks.load(Ordering::Relaxed) >= 2);
        assert!(
            parse(
                "def valid(): pass\n",
                SupportLang::Python,
                Vocab::from(&lang),
                "valid.py"
            )
            .is_ok()
        );
    }
}
