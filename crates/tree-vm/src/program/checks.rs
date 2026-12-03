use crate::base::error::Error;
use crate::program::compile::Written;
use crate::program::expr::bare as unwrapped;
use crate::syntax::Parsed;
use crate::syntax::parse::{Rule, child, first, rule, text};
use crate::syntax::yaml::fail;
use crate::tree::Node;

pub(crate) fn pattern_of(line: &Parsed) -> Option<Node<'_>> {
    Some(line.top()).filter(|n| rule(*n) != Rule::wildcard)
}

pub(crate) fn when_of(line: &Parsed) -> Option<Node<'_>> {
    child(line.root(), Rule::expr)
}

/// A general rule that sets a tag after a specific one on the same kind would always win.
pub(crate) fn cancelled_tags(stage: &str, pairs: &[Written]) -> Result<(), Error> {
    for (later, general) in pairs.iter().enumerate() {
        let Some(kind) = pattern_of(&general.rule).and_then(bare) else {
            continue;
        };
        if when_of(&general.rule).is_some() {
            continue;
        }
        let overwrites: Vec<_> = notes(general).into_iter().map(note_parts).collect();
        let specifics =
            (pairs[..later].iter()).filter(|s| pattern_of(&s.rule).and_then(anchor) == Some(kind));
        for specific in specifics {
            for (key, on, value) in notes(specific).into_iter().map(note_parts) {
                let clash =
                    (overwrites.iter()).any(|&(k, o, v)| k == key && o == on && !same(v, value));
                if clash {
                    return Err(fail(
                        general.entry,
                        "rule_order_clash",
                        format!(
                            "{}: stage {stage}: {:?} sets #{key} on every node {:?} matches, so the earlier \
                         rule's value never stays; put the general rule first",
                            general.origin,
                            general.rule.src(),
                            specific.rule.src()
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn notes<'p>(w: &'p Written<'_>) -> Vec<Node<'p>> {
    let Some(value) = &w.rewrite else {
        return Vec::new();
    };
    let top = value.top();
    match rule(top) {
        Rule::build => top.children().filter(|n| rule(*n) == Rule::note).collect(),
        _ => Vec::new(),
    }
}

fn note_parts(note: Node<'_>) -> (&str, Option<&str>, Node<'_>) {
    let value = note.children().last().expect("a note has a value");
    (text(first(note)), child(note, Rule::kind).map(text), value)
}

fn same(a: Node<'_>, b: Node<'_>) -> bool {
    let (a, b) = (unwrapped(a), unwrapped(b));
    let name = |n| text(n).trim_start_matches(['@', '$']);
    let key = |n: Node<'_>| n.children().nth(1).map(|k| text(k).trim().to_owned());
    rule(a) == rule(b)
        && match rule(a) {
            Rule::note_text => text(a).trim_matches('\'') == text(b).trim_matches('\''),
            Rule::capture => name(a) == name(b),
            Rule::index => text(first(a)) == text(first(b)) && key(a) == key(b),
            _ if a.children().next().is_none() => text(a) == text(b),
            _ => {
                a.children().count() == b.children().count()
                    && a.children().zip(b.children()).all(|(x, y)| same(x, y))
            }
        }
}

fn anchor(p: Node<'_>) -> Option<&str> {
    fn kind(n: Node<'_>) -> Option<&str> {
        (rule(n) == Rule::kind).then(|| text(n))
    }
    match rule(p) {
        Rule::p_node => kind(first(p)),
        Rule::p_cap | Rule::p_var => match child(p, Rule::p_node) {
            Some(guard) => kind(first(guard)),
            None => {
                let mut kinds = child(p, Rule::test)?.children();
                match (kinds.next(), kinds.next()) {
                    (Some(k), None) => kind(k),
                    _ => None,
                }
            }
        },
        _ => None,
    }
}

fn bare(p: Node<'_>) -> Option<&str> {
    let items = |n: Node<'_>| {
        n.children()
            .skip(1)
            .filter(|c| rule(*c) != Rule::optional)
            .count()
    };
    match rule(p) {
        Rule::p_node if items(p) > 0 => None,
        Rule::p_cap if child(p, Rule::p_node).is_some_and(|g| items(g) > 0) => None,
        _ => anchor(p),
    }
}
