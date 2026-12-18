pub mod traversal;

use crate::Language;
use crate::node::{KindId, Position, Root};
use crate::source::{Doc, SgNode};
use cpu_time::ThreadTime;
use std::borrow::Cow;
use std::cell::Cell;
use std::num::NonZero;
use std::time::{Duration, Instant};
use thiserror::Error;

pub use traversal::TsPre;
pub use tree_sitter::Language as TSLanguage;
use tree_sitter::{Node, Parser, Tree};
pub use tree_sitter::{Point as TSPoint, Range as TSRange};

#[derive(Debug, Error)]
pub enum TSParseError {
    #[error("incompatible `Language` is assigned to a `Parser`.")]
    Language(#[from] tree_sitter::LanguageError),
    #[error("general error when tree-sitter fails to parse.")]
    TreeUnavailable,
}

#[inline]
fn parse_lang(
    parse_fn: impl Fn(&mut Parser) -> Option<Tree>,
    ts_lang: TSLanguage,
) -> Result<Tree, TSParseError> {
    let mut parser = Parser::new();
    parser.set_language(&ts_lang)?;
    if let Some(tree) = parse_fn(&mut parser) {
        Ok(tree)
    } else {
        Err(TSParseError::TreeUnavailable)
    }
}

#[derive(Clone)]
pub struct StrDoc<L: LanguageExt> {
    pub src: String,
    pub lang: L,
    pub tree: Tree,
    kind_names: std::sync::Arc<[&'static str]>,
}

const DEFAULT_MAX_STALL: u64 = 100_000;

const PARSE_STACK_RED_ZONE: usize = 256 * 1024;

const CHECKS_PER_CPU_CLOCK_READ: u32 = 256;

#[derive(Clone)]
pub struct CpuBudget {
    start: ThreadTime,
    budget: Duration,
    started: Instant,
    checks: Cell<u32>,
    cannot_run_out_before: Cell<Duration>,
}

impl CpuBudget {
    pub fn start(budget: Duration) -> Self {
        Self {
            start: ThreadTime::now(),
            budget,
            started: Instant::now(),
            checks: Cell::new(0),
            cannot_run_out_before: Cell::new(budget),
        }
    }

    pub fn expired(&self) -> bool {
        let checks = self.checks.get();
        self.checks.set(checks.wrapping_add(1));
        if !checks.is_multiple_of(CHECKS_PER_CPU_CLOCK_READ) {
            return false;
        }
        let wall = self.started.elapsed();
        if wall < self.cannot_run_out_before.get() {
            return false;
        }
        let spent = self.start.elapsed();
        if spent >= self.budget {
            return true;
        }
        self.cannot_run_out_before.set(wall + (self.budget - spent));
        false
    }
}

#[derive(Clone)]
pub struct ParseGuard {
    pub max_stall: u64,
    pub budget: Option<CpuBudget>,
}

impl Default for ParseGuard {
    fn default() -> Self {
        Self {
            max_stall: DEFAULT_MAX_STALL,
            budget: None,
        }
    }
}

impl ParseGuard {
    pub fn with_budget(mut self, budget: Duration) -> Self {
        self.budget = Some(CpuBudget::start(budget));
        self
    }
}

impl<L: LanguageExt> StrDoc<L> {
    pub fn try_new(src: &str, lang: L, guard: &ParseGuard) -> Result<Self, String> {
        let src = src.to_string();
        let kind_names = lang.kind_names();
        let ts_lang = lang.get_ts_language();
        let tree = parse_lang(
            |p| {
                use std::ops::ControlFlow;
                use std::sync::atomic::{AtomicU64, Ordering};

                let max_stall = guard.max_stall;
                let budget = guard.budget.clone();
                let stall_count = AtomicU64::new(0);
                let last_offset = AtomicU64::new(u64::MAX);

                let mut progress = |state: &tree_sitter::ParseState| {
                    // Bail before the native parse overflows the stack; that fault is an uncatchable SIGSEGV.
                    if stacker::remaining_stack().is_some_and(|r| r < PARSE_STACK_RED_ZONE) {
                        orbit_log_fields::warn!("tree-sitter parse aborted: stack near exhaustion");
                        return ControlFlow::Break(());
                    }
                    if let Some(budget) = &budget
                        && budget.expired()
                    {
                        orbit_log_fields::warn!("tree-sitter parse aborted: CPU budget exceeded");
                        return ControlFlow::Break(());
                    }
                    let offset = state.current_byte_offset() as u64;
                    if offset == last_offset.load(Ordering::Relaxed) {
                        if stall_count.fetch_add(1, Ordering::Relaxed) >= max_stall {
                            orbit_log_fields::warn!(
                                safe(BYTE_OFFSET) = offset,
                                safe(LIMIT) = max_stall,
                                "tree-sitter parse aborted: stalled without progress"
                            );
                            return ControlFlow::Break(());
                        }
                    } else {
                        last_offset.store(offset, Ordering::Relaxed);
                        stall_count.store(0, Ordering::Relaxed);
                    }
                    ControlFlow::Continue(())
                };

                let mut opts =
                    tree_sitter::ParseOptions::default().progress_callback(&mut progress);
                let mut read = |offset: usize, _: tree_sitter::Point| &src.as_bytes()[offset..];
                p.parse_with_options(&mut read, None, Some(opts.reborrow()))
            },
            ts_lang,
        )
        .map_err(|e| {
            if guard.budget.as_ref().is_some_and(|b| b.expired()) {
                "per-file CPU budget exceeded".to_string()
            } else {
                e.to_string()
            }
        })?;
        Ok(Self {
            src,
            lang,
            tree,
            kind_names,
        })
    }
}

impl<L: LanguageExt> Doc for StrDoc<L> {
    type Source = String;
    type Lang = L;
    type Node<'r> = Node<'r>;

    fn get_lang(&self) -> &Self::Lang {
        &self.lang
    }

    fn get_source(&self) -> &Self::Source {
        &self.src
    }

    fn root_node(&self) -> Node<'_> {
        self.tree.root_node()
    }

    fn get_node_text<'a>(&'a self, node: &Self::Node<'a>) -> Cow<'a, str> {
        Cow::Borrowed(&self.src[node.start_byte()..node.end_byte()])
    }

    fn node_kind<'a>(&'a self, node: &Self::Node<'a>) -> Cow<'a, str> {
        match self.kind_names.get(node.kind_id() as usize) {
            Some(&name) => Cow::Borrowed(name),
            None => Cow::Borrowed(Node::kind(node)),
        }
    }
}

struct NodeWalker<'tree> {
    cursor: tree_sitter::TreeCursor<'tree>,
    count: usize,
}

impl<'tree> Iterator for NodeWalker<'tree> {
    type Item = Node<'tree>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.count == 0 {
            return None;
        }
        let ret = Some(self.cursor.node());
        self.cursor.goto_next_sibling();
        self.count -= 1;
        ret
    }
}

impl ExactSizeIterator for NodeWalker<'_> {
    fn len(&self) -> usize {
        self.count
    }
}

impl<'r> SgNode<'r> for Node<'r> {
    fn parent(&self) -> Option<Self> {
        Node::parent(self)
    }

    fn ancestors(&self, root: Self) -> impl Iterator<Item = Self> {
        let mut ancestor = Some(root);
        let self_id = self.id();
        std::iter::from_fn(move || {
            let inner = ancestor.take()?;
            if inner.id() == self_id {
                return None;
            }
            ancestor = inner.child_with_descendant(*self);
            Some(inner)
        })
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
    }

    fn dfs(&self) -> impl Iterator<Item = Self> {
        TsPre::new(self)
    }

    fn child(&self, nth: usize) -> Option<Self> {
        Node::child(self, nth as u32)
    }

    fn children(&self) -> impl ExactSizeIterator<Item = Self> {
        let mut cursor = self.walk();
        cursor.goto_first_child();
        NodeWalker {
            cursor,
            count: self.child_count(),
        }
    }

    fn child_by_field_id(&self, field_id: u16) -> Option<Self> {
        Node::child_by_field_id(self, field_id)
    }

    fn next(&self) -> Option<Self> {
        self.next_sibling()
    }

    fn prev(&self) -> Option<Self> {
        self.prev_sibling()
    }

    fn next_all(&self) -> impl Iterator<Item = Self> {
        let node = self.parent().unwrap_or(*self);
        let mut cursor = node.walk();
        cursor.goto_first_child_for_byte(self.start_byte());
        std::iter::from_fn(move || {
            if cursor.goto_next_sibling() {
                Some(cursor.node())
            } else {
                None
            }
        })
    }

    fn prev_all(&self) -> impl Iterator<Item = Self> {
        let node = self.parent().unwrap_or(*self);
        let mut cursor = node.walk();
        cursor.goto_first_child_for_byte(self.start_byte());
        std::iter::from_fn(move || {
            if cursor.goto_previous_sibling() {
                Some(cursor.node())
            } else {
                None
            }
        })
    }

    fn is_named(&self) -> bool {
        Node::is_named(self)
    }

    fn is_named_leaf(&self) -> bool {
        self.named_child_count() == 0
    }

    fn is_leaf(&self) -> bool {
        self.child_count() == 0
    }

    fn kind(&self) -> Cow<'_, str> {
        Cow::Borrowed(Node::kind(self))
    }

    fn kind_id(&self) -> KindId {
        Node::kind_id(self)
    }

    fn node_id(&self) -> usize {
        self.id()
    }

    fn range(&self) -> std::ops::Range<usize> {
        self.start_byte()..self.end_byte()
    }

    fn start_pos(&self) -> Position {
        let pos = self.start_position();
        let byte = self.start_byte();
        Position::new(pos.row, pos.column, byte)
    }

    fn end_pos(&self) -> Position {
        let pos = self.end_position();
        let byte = self.end_byte();
        Position::new(pos.row, pos.column, byte)
    }

    fn is_missing(&self) -> bool {
        Node::is_missing(self)
    }

    fn is_error(&self) -> bool {
        Node::is_error(self)
    }

    fn field(&self, name: &str) -> Option<Self> {
        self.child_by_field_name(name)
    }

    fn field_children(&self, field_id: Option<u16>) -> impl Iterator<Item = Self> {
        let field_id = field_id.and_then(NonZero::new);
        let mut cursor = self.walk();
        cursor.goto_first_child();
        let mut done = field_id.is_none();

        std::iter::from_fn(move || {
            if done {
                return None;
            }
            while cursor.field_id() != field_id {
                if !cursor.goto_next_sibling() {
                    return None;
                }
            }
            let ret = cursor.node();
            if !cursor.goto_next_sibling() {
                done = true;
            }
            Some(ret)
        })
    }
}

pub trait LanguageExt: Language {
    fn get_ts_language(&self) -> TSLanguage;

    fn kind_names(&self) -> std::sync::Arc<[&'static str]> {
        let ts = self.get_ts_language();
        (0..ts.node_kind_count())
            .map(|id| ts.node_kind_for_id(id as u16).unwrap_or(""))
            .collect()
    }
}

impl<L: LanguageExt> crate::Root<StrDoc<L>> {
    pub fn try_new<S: AsRef<str>>(src: S, lang: L, guard: &ParseGuard) -> Result<Self, String> {
        let doc = StrDoc::try_new(src.as_ref(), lang, guard)?;
        Ok(Root { doc })
    }

    pub fn source(&self) -> &str {
        self.doc.get_source().as_str()
    }

    pub fn generate(self) -> String {
        self.doc.src
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "builtin-parser")]
    use super::StrDoc;
    use std::ops::ControlFlow;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn test_stall_detection_logic() {
        let max_stall: u64 = 3;
        let stall_count = AtomicU64::new(0);
        let last_offset = AtomicU64::new(u64::MAX);

        let check = |offset: u64| -> ControlFlow<()> {
            if offset == last_offset.load(Ordering::Relaxed) {
                if stall_count.fetch_add(1, Ordering::Relaxed) >= max_stall {
                    return ControlFlow::Break(());
                }
            } else {
                last_offset.store(offset, Ordering::Relaxed);
                stall_count.store(0, Ordering::Relaxed);
            }
            ControlFlow::Continue(())
        };

        assert_eq!(check(0), ControlFlow::Continue(()));
        assert_eq!(check(1), ControlFlow::Continue(()));
        assert_eq!(check(2), ControlFlow::Continue(()));

        assert_eq!(check(5), ControlFlow::Continue(()));
        assert_eq!(check(5), ControlFlow::Continue(()));
        assert_eq!(check(5), ControlFlow::Continue(()));
        assert_eq!(check(5), ControlFlow::Continue(()));
        assert_eq!(check(5), ControlFlow::Break(()));

        stall_count.store(0, Ordering::Relaxed);
        assert_eq!(check(10), ControlFlow::Continue(()));
        assert_eq!(check(11), ControlFlow::Continue(()));
        assert_eq!(check(11), ControlFlow::Continue(()));
        assert_eq!(check(11), ControlFlow::Continue(()));
        assert_eq!(check(11), ControlFlow::Continue(()));
        assert_eq!(check(11), ControlFlow::Break(()));
    }

    #[cfg(feature = "builtin-parser")]
    #[test]
    fn test_default_stall_limit_allows_valid_parse() {
        let result = StrDoc::try_new(
            "def f(x):\n    return x\n",
            crate::SupportLang::Python,
            &super::ParseGuard::default(),
        );
        assert!(
            result.is_ok(),
            "Valid Python should parse: {:?}",
            result.err()
        );
    }

    #[test]
    fn cpu_budget_expires_after_its_cpu_time_is_spent() {
        use std::time::{Duration, Instant};
        let started = cpu_time::ThreadTime::now();
        let budget = super::CpuBudget::start(Duration::from_millis(20));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !budget.expired() {
            assert!(Instant::now() < deadline, "the budget never expired");
        }
        assert!(started.elapsed() >= Duration::from_millis(20));
    }

    #[cfg(feature = "builtin-parser")]
    #[test]
    fn zero_cpu_budget_aborts_large_parse() {
        use super::ParseGuard;
        use std::time::Duration;
        let src = "def f(x):\n    return x + 1\n".repeat(50_000);
        let guard = ParseGuard::default().with_budget(Duration::ZERO);
        let result = StrDoc::try_new(&src, crate::SupportLang::Python, &guard);
        assert_eq!(
            result.err().as_deref(),
            Some("per-file CPU budget exceeded"),
            "a zero CPU budget must abort with the budget message"
        );
    }

    #[cfg(feature = "builtin-parser")]
    #[test]
    fn ample_cpu_budget_allows_parse() {
        use super::ParseGuard;
        use std::time::Duration;
        let guard = ParseGuard::default().with_budget(Duration::from_secs(300));
        let result = StrDoc::try_new(
            "def f(x):\n    return x\n",
            crate::SupportLang::Python,
            &guard,
        );
        assert!(result.is_ok(), "an ample CPU budget must not abort");
    }
}
