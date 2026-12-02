use std::sync::Arc;

use pest::Parser;
use pest::iterators::Pair;

use crate::base::error::{Error, Origin};
use crate::base::id::Id;
use crate::tree::{Building, Node, NodeSpec, Tree};

#[derive(pest_derive::Parser)]
#[grammar = "syntax/rules.pest"]
struct Grammar;

#[derive(Clone)]
pub struct Parsed(Arc<Tree<Building>>);

impl std::fmt::Debug for Parsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.src().fmt(f)
    }
}

impl Parsed {
    pub fn src(&self) -> &str {
        &self.0.source
    }

    pub fn root(&self) -> Node<'_> {
        self.0.root()
    }

    pub fn top(&self) -> Node<'_> {
        self.root()
            .children()
            .next()
            .expect("an entry rule holds a value")
    }
}

pub fn parse(
    entry: Rule,
    what: &str,
    src: &str,
    origin: Option<Arc<Origin>>,
) -> Result<Parsed, Error> {
    let mut pairs = Grammar::parse(entry, src).map_err(|e| {
        let at = match e.location {
            pest::error::InputLocation::Pos(at) | pest::error::InputLocation::Span((at, _)) => at,
        };
        let mut expected: Vec<&str> = Vec::new();
        if let pest::error::ErrorVariant::ParsingError { positives, .. } = &e.variant {
            for word in positives.iter().map(|&r| words(r)) {
                if !expected.contains(&word) {
                    expected.push(word);
                }
            }
        }
        let why = match expected.split_last() {
            _ if at == src.len() && expected.contains(&"`)`") => "unclosed `(`".to_owned(),
            None => "unexpected input".to_owned(),
            Some((last, [])) => format!("expected {last}"),
            Some((last, rest)) => format!("expected {} or {last}", rest.join(", ")),
        };
        Error::new("syntax", format!("{what} {src:?} at {at}: {why}")).within(
            origin.as_deref(),
            src,
            at,
        )
    })?;
    let top = pairs.next().expect("the grammar's entry rules match once");
    let mut tree = Tree::for_source(src.len() / 2 + 1, spec(&top), what, src);
    tree.origin = origin;
    let root = tree.root;
    load(&mut tree, root, top);
    Ok(Parsed(Arc::new(tree)))
}

fn spec(p: &Pair<'_, Rule>) -> NodeSpec {
    NodeSpec {
        kind: p.as_rule() as u16,
        start: p.as_span().start() as u32,
        end: p.as_span().end() as u32,
        named: true,
        ..Default::default()
    }
}

fn load(tree: &mut Tree<Building>, parent: Id<NodeSpec>, p: Pair<'_, Rule>) {
    for kid in p.into_inner() {
        if !matches!(
            kid.as_rule(),
            Rule::close | Rule::colon | Rule::quote_end | Rule::EOI
        ) {
            let id = tree.append(parent, spec(&kid));
            load(tree, id, kid);
        }
    }
}

fn words(expected: Rule) -> &'static str {
    match expected {
        Rule::EOI => "the end",
        Rule::close => "`)`",
        Rule::colon => "`:`",
        Rule::quote_end => "a closing quote",
        Rule::name | Rule::param | Rule::lacking => "a name",
        Rule::kind => "a kind",
        Rule::quoted | Rule::text_prefix | Rule::text_regex => "a quoted text",
        Rule::data => "%data",
        Rule::p_field | Rule::t_field => "`field:`",
        Rule::p_flag => "#tag",
        Rule::test => "a kind test",
        Rule::rekind | Rule::leaf => "-> or =>",
        Rule::optional => "?",
        Rule::negated => "!",
        Rule::expr | Rule::e_pipe | Rule::capture | Rule::literal | Rule::number => "an expression",
        Rule::call | Rule::module_path => "a function",
        Rule::lambda => "x => body",
        Rule::named => "name: value",
        Rule::index => "'pattern'",
        Rule::step => "--kind-->",
        Rule::unique => "unique",
        Rule::note => "#key=value",
        Rule::append => "+ template",
        _ => "an element",
    }
}

pub fn rule(n: Node<'_>) -> Rule {
    *Rule::all_rules()
        .iter()
        .find(|r| **r as u16 == n.kind())
        .expect("every kind is a rule")
}

pub fn origin_at(n: Node<'_>) -> Option<Arc<Origin>> {
    let origin = n.tree().origin.as_deref()?;
    Some(Arc::new(origin.shift(n.node().start as usize)))
}

pub fn text(n: Node<'_>) -> &str {
    let spec = n.node();
    &n.source()[spec.start as usize..spec.end as usize]
}

pub fn first(n: Node<'_>) -> Node<'_> {
    n.children().next().expect("the grammar puts a part here")
}

pub fn child(n: Node<'_>, of: Rule) -> Option<Node<'_>> {
    n.children().find(|c| rule(*c) == of)
}

pub fn quoted(n: Node<'_>) -> &str {
    n.children().next().map_or("", text)
}

pub fn fail(n: Node<'_>, code: &'static str, why: impl std::fmt::Display) -> Error {
    let start = n.node().start as usize;
    let origin = n.tree().origin.as_deref();
    Error::new(code, format!("at {start}: {why}")).within(origin, n.source(), start)
}
