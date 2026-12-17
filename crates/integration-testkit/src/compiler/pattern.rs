use super::operator::Operator;
use super::terms::{self, Captures};
use std::fmt;

#[derive(Debug, PartialEq, Eq)]
pub struct Expression {
    pub label: Operator,
    pub head: String,
    pub items: Vec<String>,
    pub children: Vec<Self>,
}

impl Expression {
    pub fn node(label: Operator, head: impl Into<String>, children: Vec<Self>) -> Self {
        let text = head.into();
        let (head, items) = if matches!(
            label,
            Operator::Filter | Operator::Project | Operator::Aggregate | Operator::Hole
        ) {
            (String::new(), split_items(&text))
        } else {
            (text.trim().to_string(), vec![])
        };
        Self {
            label,
            head,
            items,
            children,
        }
    }
}

impl fmt::Display for Expression {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn render(node: &Expression, out: &mut fmt::Formatter<'_>, depth: usize) -> fmt::Result {
            write!(out, "({}", node.label)?;
            if !node.head.is_empty() {
                write!(out, " {}", node.head)?;
            }
            if !node.items.is_empty() {
                write!(out, " {}", node.items.join(", "))?;
            }
            for child in &node.children {
                write!(out, "\n{}", "  ".repeat(depth + 1))?;
                render(child, out, depth + 1)?;
            }
            write!(out, ")")
        }
        render(self, out, 0)
    }
}

pub fn parse(text: &str) -> Result<Expression, String> {
    struct Parser<'a> {
        text: &'a str,
        position: usize,
    }
    impl Parser<'_> {
        fn peek(&self) -> Option<u8> {
            self.text.as_bytes().get(self.position).copied()
        }
        fn whitespace(&mut self) {
            while self.peek().is_some_and(|c| c.is_ascii_whitespace()) {
                self.position += 1;
            }
        }
        fn child(&self) -> bool {
            if self.peek() != Some(b'(') {
                return false;
            }
            let label = self.text[self.position + 1..]
                .split(|c: char| c.is_whitespace() || c == ')')
                .next()
                .unwrap_or("");
            Operator::parse(label).is_ok()
        }
        fn node(&mut self) -> Result<Expression, String> {
            self.whitespace();
            if self.peek() != Some(b'(') {
                return Err(format!("expected '(' at byte {}", self.position));
            }
            self.position += 1;
            let start = self.position;
            while self
                .peek()
                .is_some_and(|c| !c.is_ascii_whitespace() && !b"()".contains(&c))
            {
                self.position += 1;
            }
            let label = &self.text[start..self.position];
            let label = Operator::parse(label)?;
            let mut head = Vec::new();
            let mut children = Vec::new();
            loop {
                self.whitespace();
                match self.peek() {
                    None => return Err(format!("unclosed pattern ({label}")),
                    Some(b')') => {
                        self.position += 1;
                        break;
                    }
                    Some(b'(') if self.child() => children.push(self.node()?),
                    _ => {
                        let start = self.position;
                        let mut depth = 0;
                        let mut quote = None;
                        let mut escaped = false;
                        while let Some(c) = self.peek() {
                            if let Some(expected) = quote {
                                if !escaped && c == expected {
                                    quote = None;
                                }
                                escaped = c == b'\\' && !escaped;
                            } else {
                                match c {
                                    b'\'' | b'"' => quote = Some(c),
                                    b'(' if depth == 0
                                        && self.position > start
                                        && self.text.as_bytes()[self.position - 1]
                                            .is_ascii_whitespace() =>
                                    {
                                        if self.child() {
                                            break;
                                        }
                                        depth += 1;
                                    }
                                    b'(' | b'[' => depth += 1,
                                    b')' if depth == 0 => break,
                                    b')' | b']' => {
                                        if depth == 0 {
                                            return Err("unexpected closing bracket".into());
                                        }
                                        depth -= 1;
                                    }
                                    b'\n' if depth == 0 => break,
                                    _ => {}
                                }
                            }
                            self.position += 1;
                        }
                        if quote.is_some() || depth != 0 {
                            return Err("unclosed expression or string".into());
                        }
                        head.push(self.text[start..self.position].trim());
                    }
                }
            }
            if label == Operator::Sequence && (!head.is_empty() || !children.is_empty()) {
                return Err("(...) cannot have text or children".into());
            }
            if label == Operator::Hole && (!head.is_empty() || !children.is_empty()) {
                return Err("(_) is a subtree hole; it cannot have text or children".into());
            }
            let result = Expression::node(label, head.join("\n"), children);
            terms::scan(&result.head, true)?;
            for item in &result.items {
                terms::scan(item, false)?;
            }
            if result.items.iter().filter(|item| *item == "...").count() > 1 {
                return Err("only one item-list '...' is allowed".into());
            }
            Ok(result)
        }
    }
    let mut parser = Parser { text, position: 0 };
    let result = parser.node()?;
    parser.whitespace();
    if parser.peek().is_some() {
        return Err("trailing input".into());
    }
    if result.label == Operator::Sequence {
        return Err("(...) is only valid in a child sequence".into());
    }
    Ok(result)
}

fn split_items(text: &str) -> Vec<String> {
    let mut items = Vec::new();
    let mut start = 0;
    let mut depth = 0;
    let mut quote = None;
    let mut escaped = false;
    for (index, c) in text.char_indices() {
        if let Some(expected) = quote {
            if !escaped && c == expected {
                quote = None;
            }
            escaped = c == '\\' && !escaped;
        } else {
            match c {
                '\'' | '"' => quote = Some(c),
                '(' | '[' => depth += 1,
                ')' | ']' => depth -= 1,
                ',' | '\n' if depth == 0 => {
                    if !text[start..index].trim().is_empty() {
                        items.push(text[start..index].trim().into());
                    }
                    start = index + c.len_utf8();
                }
                _ => {}
            }
        }
    }
    if !text[start..].trim().is_empty() {
        items.push(text[start..].trim().into());
    }
    items
}

pub fn matches(
    pattern: &Expression,
    actual: &Expression,
    captures: &Captures,
    strict: bool,
) -> Option<Captures> {
    matches_then(pattern, actual, captures, strict, &mut Some)
}

fn matches_then(
    pattern: &Expression,
    actual: &Expression,
    captures: &Captures,
    strict: bool,
    next: terms::Next,
) -> Option<Captures> {
    if pattern.label == Operator::Hole
        && pattern.head.is_empty()
        && pattern.items.is_empty()
        && pattern.children.is_empty()
    {
        return (!(strict && hides_access(actual)))
            .then(|| next(captures.clone()))
            .flatten();
    }
    if pattern.label != Operator::Hole && pattern.label != actual.label {
        return None;
    }
    let mut rest = |captures: Captures| {
        let guard = if strict && actual.label == Operator::Filter {
            terms::guards_access
        } else {
            terms::unguarded
        };
        terms::match_items(
            &pattern.items,
            &actual.items,
            guard,
            &captures,
            &mut |captures| children(&pattern.children, &actual.children, &captures, strict, next),
        )
    };
    if pattern.head.is_empty() || pattern.head == "_" {
        return rest(captures.clone());
    }
    terms::match_text(&pattern.head, &actual.head, captures, &mut rest)
}

fn children(
    patterns: &[Expression],
    nodes: &[Expression],
    captures: &Captures,
    strict: bool,
    next: terms::Next,
) -> Option<Captures> {
    match patterns.split_first() {
        None if nodes.is_empty() => next(captures.clone()),
        None => None,
        Some((first, rest)) if first.label == Operator::Sequence => (0..=nodes.len())
            .take_while(|&offset| offset == 0 || !(strict && hides_access(&nodes[offset - 1])))
            .find_map(|offset| children(rest, &nodes[offset..], captures, strict, next)),
        Some((first, rest)) => {
            let (node, remaining) = nodes.split_first()?;
            matches_then(first, node, captures, strict, &mut |captures| {
                children(rest, remaining, &captures, strict, next)
            })
        }
    }
}

fn hides_access(node: &Expression) -> bool {
    matches!(
        node.label,
        Operator::NodeScan
            | Operator::EdgeScan
            | Operator::Scan
            | Operator::Deduplicate
            | Operator::Join
            | Operator::SemiJoin
            | Operator::Limit
            | Operator::Offset
    ) || (node.label == Operator::Filter
        && node.items.iter().any(|item| terms::guards_access(item)))
        || node.children.iter().any(hides_access)
}

pub fn equivalent(expected: &Expression, actual: &Expression) -> bool {
    let none = Captures::new();
    expected.label == actual.label
        && terms::match_text(&expected.head, &actual.head, &none, &mut Some).is_some()
        && same_items(expected, actual)
        && expected.children.len() == actual.children.len()
        && expected
            .children
            .iter()
            .zip(&actual.children)
            .all(|(expected, actual)| equivalent(expected, actual))
}

fn same_items(expected: &Expression, actual: &Expression) -> bool {
    let none = Captures::new();
    if expected.label == Operator::Filter {
        return terms::match_items(
            &expected.items,
            &actual.items,
            terms::unguarded,
            &none,
            &mut Some,
        )
        .is_some();
    }
    let split = |node: &Expression| -> (Vec<String>, Vec<String>) {
        node.items
            .iter()
            .cloned()
            .partition(|item| item.starts_with("group ") && !item.contains(" AS "))
    };
    let ((expected_groups, expected_outputs), (actual_groups, actual_outputs)) =
        (split(expected), split(actual));
    terms::match_items(
        &expected_groups,
        &actual_groups,
        terms::unguarded,
        &none,
        &mut Some,
    )
    .is_some()
        && expected_outputs.len() == actual_outputs.len()
        && expected_outputs
            .iter()
            .zip(&actual_outputs)
            .all(|(expected, actual)| {
                terms::match_text(expected, actual, &none, &mut Some).is_some()
            })
}

pub fn find(
    actual: &Expression,
    pattern: &Expression,
    captures: &Captures,
    strict: bool,
) -> Vec<Captures> {
    matches(pattern, actual, captures, strict)
        .into_iter()
        .chain(
            actual
                .children
                .iter()
                .flat_map(|child| find(child, pattern, captures, strict)),
        )
        .collect()
}

pub fn variables(pattern: &Expression) -> Result<Vec<String>, String> {
    let mut names = terms::scan(&pattern.head, true)?.names;
    for item in &pattern.items {
        names.extend(terms::scan(item, false)?.names);
    }
    for child in &pattern.children {
        names.extend(variables(child)?);
    }
    Ok(names)
}

pub fn childless(pattern: &Expression) -> Option<Operator> {
    if pattern.label.has_children() && pattern.children.is_empty() {
        return Some(pattern.label);
    }
    pattern.children.iter().find_map(childless)
}

pub fn has_holes(pattern: &Expression) -> bool {
    matches!(pattern.label, Operator::Hole | Operator::Sequence)
        || std::iter::once(&pattern.head)
            .chain(&pattern.items)
            .any(|text| terms::scan(text, true).is_ok_and(|scan| scan.holes))
        || pattern.children.iter().any(has_holes)
}

pub fn closest<'a>(actual: &'a Expression, pattern: &Expression) -> Option<&'a Expression> {
    if actual.label == pattern.label {
        return Some(actual);
    }
    actual
        .children
        .iter()
        .find_map(|child| closest(child, pattern))
}
