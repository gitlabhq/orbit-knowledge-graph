use anyhow::Result;

use grep_regex::{RegexMatcher, RegexMatcherBuilder};

use super::Options;

use super::rank::assignment;

pub(super) struct Term {
    pub(super) raw: String,
    regex: Option<(regex::Regex, regex::Regex)>,
    pub(super) assign: Option<regex::Regex>,
    folded: bool,
}

impl Term {
    pub(super) fn is_regex(&self) -> bool {
        self.regex.is_some()
    }

    pub(super) fn parse(raw: &str) -> Self {
        let pattern = raw.contains([
            '\\', '.', '*', '+', '?', '(', ')', '[', ']', '{', '}', '^', '$',
        ]);
        let regex = pattern
            .then(|| {
                let line = regex::Regex::new(&format!("(?i){raw}")).ok()?;
                let whole = regex::Regex::new(&format!("(?i)^(?:{raw})$")).ok()?;
                Some((line, whole))
            })
            .flatten();
        let assign = regex.is_none().then(|| assignment(raw)).flatten();
        Self {
            raw: raw.to_string(),
            regex,
            assign,
            folded: false,
        }
    }

    pub(super) fn literal(&self) -> Self {
        Self {
            raw: self.raw.clone(),
            regex: None,
            assign: assignment(&self.raw),
            folded: false,
        }
    }

    pub(super) fn fold(&self) -> Self {
        Self {
            raw: self.raw.clone(),
            regex: self.regex.clone(),
            assign: self.assign.clone(),
            folded: !self.is_regex(),
        }
    }

    fn pattern(&self) -> String {
        match (&self.regex, self.folded) {
            (Some(_), _) => self.raw.clone(),
            (None, true) if !compact(&self.raw).is_empty() => compact(&self.raw)
                .chars()
                .map(|c| regex::escape(&c.to_string()))
                .collect::<Vec<_>>()
                .join("[-_\\t ]*"),
            (None, _) => regex::escape(&self.raw),
        }
    }

    pub(super) fn mentions(&self, name: &str) -> bool {
        match &self.regex {
            Some((line, _)) => line.is_match(name),
            None => !compact(&self.raw).is_empty() && compact(name).contains(&compact(&self.raw)),
        }
    }

    pub(super) fn names(&self, name: &str) -> bool {
        match &self.regex {
            Some((_, whole)) => whole.is_match(name),
            None => !compact(name).is_empty() && compact(name) == compact(&self.raw),
        }
    }
}

fn compact(text: &str) -> String {
    text.chars()
        .filter(|c| !(c.is_whitespace() || *c == '_' || *c == '-'))
        .flat_map(char::to_lowercase)
        .collect()
}

pub(super) fn matcher(alternatives: &[Term], options: &Options) -> Result<RegexMatcher> {
    let pattern = alternatives
        .iter()
        .map(|term| format!("(?:{})", term.pattern()))
        .collect::<Vec<_>>()
        .join("|");

    let ignore_case = options.ignore_case || alternatives.iter().any(|term| term.folded);
    Ok(RegexMatcherBuilder::new()
        .case_insensitive(ignore_case)
        .case_smart(options.smart_case && !ignore_case)
        .word(options.word)
        .line_terminator(Some(b'\n'))
        .build(&pattern)?)
}

pub(super) fn parse_query(query: &str, fixed: bool) -> Option<Vec<Term>> {
    let alternatives = orbit_search::query_alternatives(query).ok()?;
    let terms = alternatives.iter().map(|raw| Term::parse(raw));

    Some(match fixed {
        true => terms.map(|term| term.literal()).collect(),
        false => terms.collect(),
    })
}

pub(super) fn matcher_for(query: &str, options: &Options) -> Result<RegexMatcher> {
    let terms = parse_query(query, options.fixed)
        .ok_or_else(|| anyhow::anyhow!("no usable search terms in query: {query:?}"))?;
    Ok(matcher_or_literal(terms, options)?.1)
}

pub(super) fn matcher_or_literal(
    terms: Vec<Term>,
    options: &Options,
) -> Result<(Vec<Term>, RegexMatcher)> {
    if let Ok(matcher) = matcher(&terms, options) {
        return Ok((terms, matcher));
    }

    let literal: Vec<Term> = terms.iter().map(Term::literal).collect();
    let matcher = matcher(&literal, options)?;
    Ok((literal, matcher))
}
