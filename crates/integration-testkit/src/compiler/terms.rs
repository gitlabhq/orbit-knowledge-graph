use std::collections::BTreeMap;

pub type Captures = BTreeMap<String, Expr>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Term {
    Atom(String),
    Group(char, Vec<Self>),
}

const OPEN: &str = "...";
const SET: char = '{';
const PAIRS: [&str; 6] = ["<=", ">=", "!=", "<>", "->", "<-"];
const COMPARISONS: [&str; 7] = ["=", "<", "<=", ">", ">=", "!=", "<>"];
const SET_HEADS: [&str; 6] = [
    "outgoing",
    "incoming",
    "relationships",
    "tables",
    "incoming_scoped",
    "incoming_cross_scope",
];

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
                '(' | '[' => {
                    let mut inner = sequence(chars, Some(if c == '(' { ')' } else { ']' }))?;
                    if c == '('
                        && atom(terms.last()) == Some("hasAny")
                        && let [.., Term::Group(open @ '[', _)] = inner.as_mut_slice()
                    {
                        *open = SET;
                    }
                    let open = if c == '[' && in_set_position(&terms) {
                        SET
                    } else {
                        c
                    };
                    terms.push(Term::Group(open, inner));
                }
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
                    let dots = if chars.next_if_eq(&'.').is_some() {
                        OPEN
                    } else {
                        ".."
                    };
                    terms.push(Term::Atom(dots.into()));
                }
                c => {
                    let mut value = String::from(c);
                    if let Some(&next) = chars.peek()
                        && PAIRS.contains(&format!("{c}{next}").as_str())
                    {
                        value.push(chars.next().unwrap());
                    }
                    terms.push(Term::Atom(value));
                }
            }
        }
        if end.is_some() {
            return Err("unclosed expression group".into());
        }
        Ok(terms)
    }
    sequence(&mut text.chars().peekable(), None)
}

fn in_set_position(before: &[Term]) -> bool {
    let [second, first] =
        [2, 1].map(|back| atom(before.len().checked_sub(back).and_then(|at| before.get(at))));
    match (second, first) {
        (_, Some("IN")) | (Some("HAS"), Some("ANY")) | (Some("PREFIX"), Some("UNION" | "SET")) => {
            true
        }
        (Some(head), Some("=")) => SET_HEADS.contains(&head),
        _ => false,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Atom(String),
    List(char, Vec<Self>),
    Set(&'static str, Vec<Self>),
    Compare(&'static str, Box<Self>, Box<Self>),
    Not(Box<Self>),
}

fn atom(term: Option<&Term>) -> Option<&str> {
    match term {
        Some(Term::Atom(value)) => Some(value),
        _ => None,
    }
}

fn is(term: &Term, value: &str) -> bool {
    atom(Some(term)) == Some(value)
}

fn set(tag: &'static str, items: Vec<Expr>) -> Expr {
    let mut unique: Vec<Expr> = Vec::with_capacity(items.len());
    for item in items {
        if item == Expr::Atom("?".into()) || !unique.contains(&item) {
            unique.push(item);
        }
    }
    Expr::Set(tag, unique)
}

fn operand(terms: &[Term]) -> Result<Expr, String> {
    match terms {
        [Term::Atom(value)] if value == OPEN => Ok(Expr::Atom(OPEN.into())),
        [] => Err("empty operand".into()),
        _ => build(terms),
    }
}

fn list(inner: &[Term], set: bool) -> Result<Vec<Expr>, String> {
    if inner.is_empty() {
        return Ok(vec![]);
    }
    inner
        .split(|term| is(term, ","))
        .map(|part| if set { operand(part) } else { build(part) })
        .collect()
}

fn build(mut terms: &[Term]) -> Result<Expr, String> {
    while let [Term::Group('(', inner)] = terms
        && !inner.iter().any(|term| is(term, ","))
    {
        terms = inner;
    }
    if let Some(on) = terms.iter().position(|term| is(term, "ON")) {
        let mut items = sequence(&terms[..=on])?;
        items.push(build(&terms[on + 1..])?);
        return Ok(Expr::List(' ', items));
    }
    if terms.first().is_some_and(|term| is(term, "LimitBy")) {
        let keys = terms.iter().rposition(|term| is(term, "BY")).unwrap_or(0) + 1;
        let mut items = sequence(&terms[..keys])?;
        items.push(set("BY", list(&terms[keys..], true)?));
        return Ok(Expr::List(' ', items));
    }
    for connective in ["OR", "AND"] {
        let parts: Vec<_> = terms.split(|term| is(term, connective)).collect();
        if parts.len() > 1 {
            let mut operands = Vec::new();
            for part in parts {
                match operand(part)? {
                    Expr::Set(inner, nested) if inner == connective => operands.extend(nested),
                    value => operands.push(value),
                }
            }
            return Ok(set(connective, operands));
        }
    }
    if terms.len() > 1 && is(&terms[0], "NOT") {
        return Ok(Expr::Not(Box::new(build(&terms[1..])?)));
    }
    let mut found = terms.iter().enumerate().filter_map(|(at, term)| {
        COMPARISONS
            .into_iter()
            .find(|operator| is(term, operator))
            .map(|operator| (at, operator))
    });
    if let (Some((at, operator)), None) = (found.next(), found.next())
        && at > 0
        && at + 1 < terms.len()
    {
        let (left, right) = (
            Box::new(build(&terms[..at])?),
            Box::new(build(&terms[at + 1..])?),
        );
        return Ok(match operator {
            ">" => Expr::Compare("<", right, left),
            ">=" => Expr::Compare("<=", right, left),
            "<>" => Expr::Compare("!=", left, right),
            operator => Expr::Compare(operator, left, right),
        });
    }
    let mut items = sequence(terms)?;
    Ok(if items.len() == 1 {
        items.pop().unwrap()
    } else {
        Expr::List(' ', items)
    })
}

fn sequence(terms: &[Term]) -> Result<Vec<Expr>, String> {
    terms
        .iter()
        .map(|term| match term {
            Term::Atom(value) if value == OPEN => Err(
                "use '...' as a whole list item, AND/OR operand, set element, or at the end of an operator head"
                    .into(),
            ),
            Term::Atom(value) => Ok(Expr::Atom(value.clone())),
            Term::Group(SET, inner) => Ok(set("[", list(inner, true)?)),
            Term::Group(open, inner) => Ok(Expr::List(*open, list(inner, false)?)),
        })
        .collect()
}

fn one_term(value: &Expr) -> bool {
    matches!(
        value,
        Expr::Atom(_) | Expr::List('(' | '[', _) | Expr::Set("[", _)
    )
}

pub type Next<'a> = &'a mut dyn FnMut(Captures) -> Option<Captures>;

fn matches(
    pattern: &Expr,
    actual: &Expr,
    captures: &Captures,
    whole: bool,
    next: Next,
) -> Option<Captures> {
    match (pattern, actual) {
        (Expr::Atom(hole), _) if hole == "?" && (whole || one_term(actual)) => {
            next(captures.clone())
        }
        (Expr::Atom(name), actual) if name.starts_with('$') => match captures.get(name) {
            Some(bound) if bound == actual => next(captures.clone()),
            None if whole || one_term(actual) => {
                let mut captures = captures.clone();
                captures.insert(name.clone(), actual.clone());
                next(captures)
            }
            _ => None,
        },
        (Expr::List(open, pattern), Expr::List(other, actual)) if open == other => {
            positional(pattern, actual, captures, next)
        }
        (Expr::Set(tag, pattern), Expr::Set(other, actual)) if tag == other => {
            bag(pattern, actual, &[], captures, next)
        }
        (Expr::Compare(operator, left, right), Expr::Compare(other, actual_left, actual_right))
            if operator == other =>
        {
            let mut sides = |actual_left: &Expr, actual_right: &Expr| {
                matches(left, actual_left, captures, false, &mut |captures| {
                    matches(right, actual_right, &captures, false, next)
                })
            };
            sides(actual_left, actual_right).or_else(|| {
                matches!(*operator, "=" | "!=")
                    .then(|| sides(actual_right, actual_left))
                    .flatten()
            })
        }
        (Expr::Not(pattern), Expr::Not(actual)) => matches(pattern, actual, captures, false, next),
        _ if pattern == actual => next(captures.clone()),
        _ => None,
    }
}

fn positional(
    pattern: &[Expr],
    actual: &[Expr],
    captures: &Captures,
    next: Next,
) -> Option<Captures> {
    if pattern.len() != actual.len() {
        return None;
    }
    let (Some((first, rest)), Some((node, remaining))) =
        (pattern.split_first(), actual.split_first())
    else {
        return next(captures.clone());
    };
    matches(first, node, captures, false, &mut |captures| {
        positional(rest, remaining, &captures, next)
    })
}

fn bag(
    pattern: &[Expr],
    actual: &[Expr],
    guarded: &[bool],
    captures: &Captures,
    next: Next,
) -> Option<Captures> {
    let open = Expr::Atom(OPEN.into());
    let mut candidates: Vec<(&Expr, Vec<usize>)> = pattern
        .iter()
        .filter(|value| **value != open)
        .map(|value| {
            let fits = (0..actual.len())
                .filter(|&index| {
                    matches(value, &actual[index], captures, true, &mut Some).is_some()
                })
                .collect();
            (value, fits)
        })
        .collect();
    if candidates.len() > actual.len()
        || (!pattern.contains(&open) && candidates.len() != actual.len())
    {
        return None;
    }
    candidates.sort_by_key(|(value, fits)| {
        (fits.len(), pattern.iter().position(|other| other == *value))
    });
    fn assign(
        candidates: &[(&Expr, Vec<usize>)],
        actual: &[Expr],
        guarded: &[bool],
        used: &mut [bool],
        floor: usize,
        captures: &Captures,
        next: Next,
    ) -> Option<Captures> {
        let Some(((value, fits), rest)) = candidates.split_first() else {
            if guarded
                .iter()
                .zip(used.iter())
                .any(|(guarded, used)| *guarded && !used)
            {
                return None;
            }
            return next(captures.clone());
        };
        for &index in fits {
            if index < floor || used[index] {
                continue;
            }
            let floor = if rest.first().is_some_and(|(other, _)| other == value) {
                index + 1
            } else {
                0
            };
            used[index] = true;
            let result = matches(value, &actual[index], captures, true, &mut |captures| {
                assign(rest, actual, guarded, used, floor, &captures, next)
            });
            used[index] = false;
            if result.is_some() {
                return result;
            }
        }
        None
    }
    let mut tried = Vec::new();
    assign(
        &candidates,
        actual,
        guarded,
        &mut vec![false; actual.len()],
        0,
        captures,
        &mut |captures| {
            if tried.contains(&captures) {
                return None;
            }
            tried.push(captures.clone());
            next(captures)
        },
    )
}

pub fn match_items(
    pattern: &[String],
    actual: &[String],
    guard: fn(&str) -> bool,
    captures: &Captures,
    next: Next,
) -> Option<Captures> {
    let parse = |texts: &[String]| -> Option<Vec<Expr>> {
        texts
            .iter()
            .map(|text| operand(&parse(text).ok()?).ok())
            .collect()
    };
    let guarded: Vec<bool> = actual.iter().map(|item| guard(item)).collect();
    bag(&parse(pattern)?, &parse(actual)?, &guarded, captures, next)
}

pub fn match_text(
    pattern: &str,
    actual: &str,
    captures: &Captures,
    next: Next,
) -> Option<Captures> {
    let (pattern, actual) = (parse(pattern).ok()?, parse(actual).ok()?);
    if let (Ok(whole), Ok(target)) = (build(&pattern), build(&actual))
        && let Some(found) = matches(&whole, &target, captures, false, &mut *next)
    {
        return Some(found);
    }
    let (last, prefix) = pattern.split_last()?;
    if !is(last, OPEN) {
        return None;
    }
    matches(
        &build(prefix).ok()?,
        &build(actual.get(..prefix.len())?).ok()?,
        captures,
        false,
        next,
    )
}

pub fn guards_access(text: &str) -> bool {
    const COLUMNS: [&str; 6] = [
        "_deleted",
        "traversal_path",
        "project_id",
        "id",
        "source_id",
        "target_id",
    ];
    parse(text).is_ok_and(|terms| {
        fn any(terms: &[Term]) -> bool {
            terms.iter().any(|term| match term {
                Term::Atom(value) => COLUMNS.contains(&value.as_str()),
                Term::Group(_, inner) => any(inner),
            })
        }
        any(&terms)
    })
}

pub fn unguarded(_: &str) -> bool {
    false
}

pub struct Scan {
    pub names: Vec<String>,
    pub holes: bool,
}

pub fn scan(text: &str, allow_prefix: bool) -> Result<Scan, String> {
    fn walk(terms: &[Term], scan: &mut Scan) -> Result<(), String> {
        for term in terms {
            match term {
                Term::Atom(name) if name == "$" => {
                    return Err("capture needs a name after '$'".into());
                }
                Term::Atom(name) if name.starts_with('$') => {
                    scan.names.push(name.clone());
                    scan.holes = true;
                }
                Term::Atom(name) => scan.holes |= matches!(name.as_str(), "?" | "_" | OPEN),
                Term::Group(_, children) => walk(children, scan)?,
            }
        }
        Ok(())
    }
    let terms = parse(text)?;
    match terms.split_last() {
        Some((last, prefix)) if is(last, OPEN) && (allow_prefix || prefix.is_empty()) => {
            build(&terms).or_else(|_| build(prefix))
        }
        _ => build(&terms),
    }?;
    let mut scan = Scan {
        names: vec![],
        holes: false,
    };
    walk(&terms, &mut scan)?;
    Ok(scan)
}
