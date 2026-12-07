use std::ops::ControlFlow;

use tree_vm::Vocabulary;
use tree_vm::{Axis, Stop};
use tree_vm::{NodeSpec, Tree};

pub struct Grammar {
    name: &'static str,
    language: tree_sitter::Language,
}

impl Grammar {
    pub fn kinds(&self) -> impl Iterator<Item = &'static str> + '_ {
        let ts = &self.language;
        (0..ts.node_kind_count() as u16).filter_map(|id| ts.node_kind_for_id(id))
    }
    pub fn new(name: &'static str, language: tree_sitter::Language) -> Self {
        Grammar { name, language }
    }

    pub fn parse(
        &self,
        source: &str,
        lang: &Vocabulary,
        label: &str,
        sentinel: &tree_vm::Meter,
        max_depth: usize,
    ) -> Result<(Tree, Option<Stop>), Stop> {
        sentinel.spend()?;
        CACHE.with(|cache| {
            let mut c = cache.borrow_mut();
            c.ensure(self, lang);
            c.parser.reset();
            let mut stopped = None;
            let mut guard = parse_guard();
            let mut progress = |state: &tree_sitter::ParseState| {
                let stop = match sentinel.spend() {
                    Ok(()) => match guard(state.current_byte_offset()) {
                        ControlFlow::Continue(()) => return ControlFlow::Continue(()),
                        ControlFlow::Break((reason, axis, spent, limit)) => {
                            Stop::new(reason, label, axis, spent, limit)
                        }
                    },
                    Err(error) => error,
                };
                stopped = Some(stop);
                ControlFlow::Break(())
            };
            let mut input = |offset: usize, _: tree_sitter::Point| {
                source.as_bytes().get(offset..).unwrap_or(&[])
            };
            let options = tree_sitter::ParseOptions::new().progress_callback(&mut progress);
            let ts_tree = c
                .parser
                .parse_with_options(&mut input, None, Some(options))
                .ok_or_else(|| {
                    stopped.unwrap_or_else(|| Stop::new("parse", label, Axis::Fail, 0, 0))
                })?;
            sentinel.spend()?;
            let (tree, depth) = from_tree_sitter(
                source, &ts_tree, lang, &c.kinds, &c.fields, label, max_depth,
            );
            sentinel.spend()?;
            let cut = depth.map(|depth| Stop::cut("depth", label, depth as u64, max_depth as u64));
            Ok((tree, cut))
        })
    }
}

fn node(ts: tree_sitter::Node, kind: u32, field: u32, sym: u32) -> NodeSpec {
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
    lang: &Vocabulary,
    kind_map: &[u32],
    field_map: &[u32],
    label: &str,
    max_depth: usize,
) -> (Tree, Option<usize>) {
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
    let mut tree = Tree::new(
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
    lang: Option<&'static str>,
    kinds: Vec<u32>,
    fields: Vec<u32>,
    parser: tree_sitter::Parser,
}

impl TsCache {
    fn ensure(&mut self, grammar: &Grammar, lang: &Vocabulary) {
        let key = grammar.name;
        if self.lang == Some(key) {
            return;
        }
        let ts = &grammar.language;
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
            .set_language(ts)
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

const MAX_STALL: usize = 100_000;
const PARSE_STACK_RESERVE: usize = 256 * 1024;

fn parse_guard() -> impl FnMut(usize) -> ControlFlow<(&'static str, Axis, u64, u64)> {
    let (mut last_offset, mut stalled) = (usize::MAX, 0);
    move |offset| {
        if let Some(left) = stacker::remaining_stack().filter(|&left| left < PARSE_STACK_RESERVE) {
            let reserve = PARSE_STACK_RESERVE;
            return ControlFlow::Break(("stack", Axis::Bytes, left as u64, reserve as u64));
        }
        if offset != last_offset {
            (last_offset, stalled) = (offset, 0);
            return ControlFlow::Continue(());
        }
        stalled += 1;
        match stalled > MAX_STALL {
            true => ControlFlow::Break(("parse", Axis::Steps, stalled as u64, MAX_STALL as u64)),
            false => ControlFlow::Continue(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::language::Language;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;

    fn grammar(name: &str) -> &'static Grammar {
        match Language::named(name).unwrap().grammar() {
            crate::frontend::Grammar::TreeSitter(grammar) => grammar,
            crate::frontend::Grammar::Native(_) => unreachable!("{name} is tree-sitter"),
        }
    }

    fn parse(source: &str, name: &str, label: &str) -> Result<Tree, Stop> {
        let vocab = tree_vm::Vocabulary::default();
        (grammar(name).parse(source, vocab.vocab(), label, &tree_vm::Meter::none(), 0))
            .map(|(tree, _)| tree)
    }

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
            .spawn(move || parse(&source, "python", "main.py").err())
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert_eq!(killed.label, "stack");
        assert!(killed.axis == Axis::Bytes && killed.spent < killed.limit);
    }

    #[test]
    fn a_tree_far_past_the_depth_limit_is_cut_in_linear_time() {
        let levels = 50_000;
        let source = format!("{}{}", "{\n".repeat(levels), "}\n".repeat(levels));
        let started = cpu_time::ThreadTime::now();
        let vocab = tree_vm::Vocabulary::default();
        let killed = grammar("javascript")
            .parse(
                &source,
                vocab.vocab(),
                "deep.js",
                &tree_vm::Meter::none(),
                10,
            )
            .unwrap()
            .1
            .unwrap();
        assert!(killed.limit == 10 && killed.spent > levels as u64);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_tree_cut_at_the_depth_limit_reports_its_real_depth() {
        let source = format!("x = {}1{}\n", "[".repeat(50), "]".repeat(50));
        let vocab = tree_vm::Vocabulary::default();
        let killed = grammar("python")
            .parse(
                &source,
                vocab.vocab(),
                "deep.py",
                &tree_vm::Meter::none(),
                10,
            )
            .unwrap()
            .1
            .unwrap();
        assert!(killed.limit == 10 && killed.spent > 50);
    }

    #[test]
    fn parsing_can_cancel_mid_file_and_reuse_the_parser() {
        let checks = Arc::new(AtomicUsize::new(0));
        let observed = checks.clone();
        let sentinel = tree_vm::Meter::none().cancel(Arc::new(move || {
            observed.fetch_add(1, Ordering::Relaxed) > 0
        }));
        let lang = tree_vm::Vocabulary::default();
        let source = "def example():\n    return 42\n".repeat(20000);
        let error = grammar("python")
            .parse(&source, lang.vocab(), "large.py", &sentinel, 0)
            .err()
            .unwrap();
        assert_eq!(error.label, "cancelled");
        assert!(checks.load(Ordering::Relaxed) >= 2);
        assert!(parse("def valid(): pass\n", "python", "valid.py").is_ok());
    }
}
