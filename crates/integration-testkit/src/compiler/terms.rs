use std::collections::BTreeMap;

pub type Captures = BTreeMap<String, Expr>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Term {
    Atom(String),
    Group(char, Vec<Self>),
}

pub fn parse(text: &str) -> Result<Vec<Term>, String> {
    fn sequence(
        chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
        end: Option<char>,
    ) -> Result<Vec<Term>, String> {
        let mut terms = Vec::new();
        while let Some(c) = chars.next() {
            match c {
                c if c.is_whitespace() => {}
                ')' | ']' => {
                    if Some(c) != end {
                        return Err(format!("unexpected '{c}'"));
                    }
                    return Ok(terms);
                }
                '(' | '[' => terms.push(Term::Group(
                    c,
                    sequence(chars, Some(if c == '(' { ')' } else { ']' }))?,
                )),
                '\'' | '"' => {
                    let mut value = String::from(c);
                    let mut escaped = false;
                    loop {
                        let next = chars.next().ok_or("unterminated string")?;
                        value.push(next);
                        if next == c && !escaped {
                            break;
                        }
                        escaped = next == '\\' && !escaped;
                    }
                    terms.push(Term::Atom(value));
                }
                c if c.is_alphanumeric() || matches!(c, '_' | '$') => {
                    let mut value = String::from(c);
                    while chars
                        .peek()
                        .is_some_and(|c| c.is_alphanumeric() || *c == '_')
                    {
                        value.push(chars.next().unwrap());
                    }
                    terms.push(Term::Atom(value));
                }
                '.' if chars.peek() == Some(&'.') => {
                    chars.next();
                    if chars.peek() == Some(&'.') {
                        chars.next();
                        terms.push(Term::Atom("...".into()));
                    } else {
                        terms.push(Term::Atom("..".into()));
                    }
                }
                c => terms.push(Term::Atom(c.to_string())),
            }
        }
        if end.is_some() {
            return Err("unclosed expression group".into());
        }
        Ok(terms)
    }
    sequence(&mut text.chars().peekable(), None)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Atom(String),
    Seq(Vec<Self>),
    List {
        open: char,
        set: bool,
        items: Vec<Self>,
    },
    Bag(&'static str, Vec<Self>),
    Compare(&'static str, Box<Self>, Box<Self>),
    Not(Box<Self>),
}

const OPEN: &str = "...";
const SET_HEADS: [&str; 6] = [
    "outgoing",
    "incoming",
    "relationships",
    "tables",
    "incoming_scoped",
    "incoming_cross_scope",
];

pub fn expression(text: &str) -> Result<Expr, String> {
    build(&parse(text)?)
}

fn atom(term: Option<&Term>) -> Option<&str> {
    match term {
        Some(Term::Atom(value)) => Some(value),
        _ => None,
    }
}

fn operand(terms: &[Term]) -> Result<Expr, String> {
    match terms {
        [Term::Atom(value)] if value == OPEN => Ok(Expr::Atom(OPEN.into())),
        [] => Err("empty operand".into()),
        _ => build(terms),
    }
}

fn split<'a>(terms: &'a [Term], separator: &str) -> Vec<&'a [Term]> {
    terms
        .split(|term| atom(Some(term)) == Some(separator))
        .collect()
}

fn build(mut terms: &[Term]) -> Result<Expr, String> {
    while let [Term::Group('(', inner)] = terms {
        if inner.iter().any(|term| atom(Some(term)) == Some(",")) {
            break;
        }
        terms = inner;
    }
    if let Some(on) = terms.iter().position(|term| atom(Some(term)) == Some("ON")) {
        let mut items = sequence(&terms[..=on])?;
        items.push(build(&terms[on + 1..])?);
        return Ok(Expr::Seq(items));
    }
    if atom(terms.first()) == Some("LimitBy") {
        let keys = terms
            .iter()
            .rposition(|term| atom(Some(term)) == Some("BY"))
            .unwrap_or(0)
            + 1;
        let mut items = sequence(&terms[..keys])?;
        items.push(Expr::List {
            open: ' ',
            set: true,
            items: list(&terms[keys..], true)?,
        });
        return Ok(Expr::Seq(items));
    }
    for connective in ["OR", "AND"] {
        let parts = split(terms, connective);
        if parts.len() > 1 {
            let mut operands = Vec::new();
            for part in parts {
                match operand(part)? {
                    Expr::Bag(inner, nested) if inner == connective => operands.extend(nested),
                    value => operands.push(value),
                }
            }
            return Ok(Expr::Bag(connective, operands));
        }
    }
    if atom(terms.first()) == Some("NOT") && terms.len() > 1 {
        return Ok(Expr::Not(Box::new(build(&terms[1..])?)));
    }
    if let Some((start, length, operator)) = comparison(terms) {
        let (left, right) = (build(&terms[..start])?, build(&terms[start + length..])?);
        return Ok(match operator {
            ">" => Expr::Compare("<", Box::new(right), Box::new(left)),
            ">=" => Expr::Compare("<=", Box::new(right), Box::new(left)),
            "<>" => Expr::Compare("!=", Box::new(left), Box::new(right)),
            operator => Expr::Compare(operator, Box::new(left), Box::new(right)),
        });
    }
    let mut items = sequence(terms)?;
    Ok(if items.len() == 1 {
        items.pop().unwrap()
    } else {
        Expr::Seq(items)
    })
}

fn comparison(terms: &[Term]) -> Option<(usize, usize, &'static str)> {
    let mut found = None;
    let mut index = 0;
    while index < terms.len() {
        let next = atom(terms.get(index + 1));
        let operator = match (atom(terms.get(index)), next) {
            (Some("<" | ">" | "!"), Some("=")) | (Some("<"), Some(">")) => {
                let operator = match atom(terms.get(index)) {
                    Some("<") if next == Some(">") => "<>",
                    Some("<") => "<=",
                    Some(">") => ">=",
                    _ => "!=",
                };
                Some((operator, 2))
            }
            (Some(">"), _) if index > 0 && atom(terms.get(index - 1)) == Some("-") => None,
            (Some("<"), Some("-")) => None,
            (Some("="), _) => Some(("=", 1)),
            (Some("<"), _) => Some(("<", 1)),
            (Some(">"), _) => Some((">", 1)),
            _ => None,
        };
        if let Some((operator, length)) = operator {
            if found.is_some() {
                return None;
            }
            found = Some((index, length, operator));
            index += length;
        } else {
            index += 1;
        }
    }
    found.filter(|(start, length, _)| *start > 0 && start + length < terms.len())
}

fn sequence(terms: &[Term]) -> Result<Vec<Expr>, String> {
    terms
        .iter()
        .enumerate()
        .map(|(index, term)| match term {
            Term::Atom(value) if value == OPEN => Err(
                "use '...' as a whole list item, AND/OR operand, set element, or at the end of an operator head"
                    .into(),
            ),
            Term::Atom(value) => Ok(Expr::Atom(value.clone())),
            Term::Group(open, inner) => {
                let before = |back: usize| index.checked_sub(back).and_then(|at| atom(terms.get(at)));
                let set = *open == '['
                    && (before(1) == Some("IN")
                        || (before(2) == Some("HAS") && before(1) == Some("ANY"))
                        || (before(2) == Some("PREFIX")
                            && matches!(before(1), Some("UNION" | "SET")))
                        || (before(1) == Some("=")
                            && before(2).is_some_and(|name| SET_HEADS.contains(&name))));
                let mut items = list(inner, set)?;
                if before(1) == Some("hasAny")
                    && let [_, Expr::List { open: '[', set, .. }] = items.as_mut_slice()
                {
                    *set = true;
                }
                Ok(Expr::List {
                    open: *open,
                    set,
                    items,
                })
            }
        })
        .collect()
}

fn list(inner: &[Term], set: bool) -> Result<Vec<Expr>, String> {
    if inner.is_empty() {
        return Ok(vec![]);
    }
    split(inner, ",")
        .into_iter()
        .map(|part| if set { operand(part) } else { build(part) })
        .collect()
}

fn one_term(value: &Expr) -> bool {
    matches!(
        value,
        Expr::Atom(_)
            | Expr::List {
                open: '(' | '[',
                ..
            }
    )
}

fn matches(pattern: &Expr, actual: &Expr, captures: &Captures, whole: bool) -> Option<Captures> {
    match (pattern, actual) {
        (Expr::Atom(hole), _) if hole == "?" => {
            (whole || one_term(actual)).then(|| captures.clone())
        }
        (Expr::Atom(name), actual) if name.starts_with('$') => match captures.get(name) {
            Some(bound) => (bound == actual).then(|| captures.clone()),
            None if !whole && !one_term(actual) => None,
            None => {
                let mut captures = captures.clone();
                captures.insert(name.clone(), actual.clone());
                Some(captures)
            }
        },
        (Expr::Seq(pattern), Expr::Seq(actual)) => positional(pattern, actual, captures),
        (
            Expr::List {
                open,
                set,
                items: pattern,
            },
            Expr::List {
                open: other,
                set: other_set,
                items: actual,
            },
        ) if open == other && set == other_set => {
            if *set {
                bag(&distinct(pattern), &distinct(actual), captures, true)
            } else {
                positional(pattern, actual, captures)
            }
        }
        (Expr::Bag(connective, pattern), Expr::Bag(other, actual)) if connective == other => {
            bag(pattern, actual, captures, true)
        }
        (Expr::Compare(operator, left, right), Expr::Compare(other, actual_left, actual_right))
            if operator == other =>
        {
            matches(left, actual_left, captures, false)
                .and_then(|captures| matches(right, actual_right, &captures, false))
                .or_else(|| {
                    matches!(*operator, "=" | "!=")
                        .then(|| matches(left, actual_right, captures, false))
                        .flatten()
                        .and_then(|captures| matches(right, actual_left, &captures, false))
                })
        }
        (Expr::Not(pattern), Expr::Not(actual)) => matches(pattern, actual, captures, false),
        _ => (pattern == actual).then(|| captures.clone()),
    }
}

fn positional(pattern: &[Expr], actual: &[Expr], captures: &Captures) -> Option<Captures> {
    if pattern.len() != actual.len() {
        return None;
    }
    pattern
        .iter()
        .zip(actual)
        .try_fold(captures.clone(), |captures, (pattern, actual)| {
            matches(pattern, actual, &captures, false)
        })
}

fn distinct(values: &[Expr]) -> Vec<Expr> {
    let mut unique: Vec<Expr> = Vec::with_capacity(values.len());
    for value in values {
        if !unique.contains(value) {
            unique.push(value.clone());
        }
    }
    unique
}

fn bag(pattern: &[Expr], actual: &[Expr], captures: &Captures, whole: bool) -> Option<Captures> {
    let open = pattern
        .iter()
        .any(|value| *value == Expr::Atom(OPEN.into()));
    let pattern: Vec<_> = pattern
        .iter()
        .filter(|value| **value != Expr::Atom(OPEN.into()))
        .collect();
    if pattern.len() > actual.len() || (!open && pattern.len() != actual.len()) {
        return None;
    }
    let mut candidates: Vec<(&Expr, Vec<usize>)> = pattern
        .into_iter()
        .map(|value| {
            let fits = (0..actual.len())
                .filter(|&index| matches(value, &actual[index], captures, whole).is_some())
                .collect();
            (value, fits)
        })
        .collect();
    candidates.sort_by_key(|(_, fits)| fits.len());
    fn assign(
        candidates: &[(&Expr, Vec<usize>)],
        actual: &[Expr],
        used: &mut [bool],
        captures: &Captures,
        whole: bool,
    ) -> Option<Captures> {
        let Some(((value, fits), rest)) = candidates.split_first() else {
            return Some(captures.clone());
        };
        fits.iter().find_map(|&index| {
            if used[index] {
                return None;
            }
            let captures = matches(value, &actual[index], captures, whole)?;
            used[index] = true;
            let result = assign(rest, actual, used, &captures, whole);
            used[index] = false;
            result
        })
    }
    assign(
        &candidates,
        actual,
        &mut vec![false; actual.len()],
        captures,
        whole,
    )
}

pub fn match_items(pattern: &[String], actual: &[String], captures: &Captures) -> Option<Captures> {
    let parse = |texts: &[String]| -> Option<Vec<Expr>> {
        texts
            .iter()
            .map(|text| operand(&parse(text).ok()?).ok())
            .collect()
    };
    bag(&parse(pattern)?, &parse(actual)?, captures, false)
}

pub fn match_text(pattern: &str, actual: &str, captures: &Captures) -> Option<Captures> {
    matches(
        &expression(pattern).ok()?,
        &expression(actual).ok()?,
        captures,
        false,
    )
}

pub fn match_prefix(pattern: &str, actual: &str, captures: &Captures) -> Option<Captures> {
    let pattern = parse(pattern).ok()?;
    let actual = parse(actual).ok()?;
    matches(
        &build(&pattern).ok()?,
        &build(actual.get(..pattern.len())?).ok()?,
        captures,
        false,
    )
}

pub fn variables(text: &str) -> Result<Vec<String>, String> {
    fn collect(terms: &[Term], names: &mut Vec<String>) -> Result<(), String> {
        for term in terms {
            match term {
                Term::Atom(name) if name.starts_with('$') => {
                    if name.len() == 1 {
                        return Err("capture needs a name after '$'".into());
                    }
                    names.push(name.clone());
                }
                Term::Group(_, children) => collect(children, names)?,
                _ => {}
            }
        }
        Ok(())
    }
    let mut names = Vec::new();
    collect(&parse(text)?, &mut names)?;
    Ok(names)
}
