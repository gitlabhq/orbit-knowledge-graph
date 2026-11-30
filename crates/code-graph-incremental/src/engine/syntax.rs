//! Parses the strings of a rule file into their specs with one grammar,
//! `rules.pest`.

use pest::Parser;
use pest::iterators::Pair;

use super::spec::{
    Arg, At, Call, Expr, Index, Item, Kind, Line, Note, NoteValue, Pattern, Rekind, Rewrite,
    Rule as RuleSpec, ShapeArg, Step, Template, TemplateItem, Test, Text,
};
use crate::error::LoadError;

#[derive(pest_derive::Parser)]
#[grammar = "engine/rules.pest"]
struct Grammar;

type P<'i> = Pair<'i, Rule>;

fn parse<'i>(entry: Rule, what: &str, src: &'i str) -> Result<P<'i>, LoadError> {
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
        LoadError(format!("{what} {src:?} at {at}: {why}"))
    })?;
    Ok(pairs.next().expect("the grammar's entry rules match once"))
}

/// What an expected rule is, for errors.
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

/// `pattern [--kind [!attribute]--> $T] [when guard]`, or `_ [when guard]`.
pub fn rule(src: &str) -> Result<RuleSpec, LoadError> {
    let src = src.trim();
    let mut spec = RuleSpec {
        pattern: None,
        step: None,
        when: None,
        src: src.to_owned(),
    };
    for p in inner(parse(Rule::line, "rule", src)?) {
        match p.as_rule() {
            Rule::wildcard | Rule::EOI => {}
            Rule::step => {
                let mut parts = inner(p);
                let kind = text(parts.next());
                let (lacking, target) = match (parts.next(), parts.next()) {
                    (Some(l), Some(t)) => (Some(text(inner(l).next())), text(Some(t))),
                    (Some(t), None) => (None, text(Some(t))),
                    _ => unreachable!("a step names its target"),
                };
                spec.step = Some(Step {
                    kind,
                    lacking,
                    target,
                });
            }
            Rule::expr => spec.when = Some(expr(p)),
            _ => spec.pattern = Some(pattern(p)),
        }
    }
    Ok(spec)
}

/// A rewrite's value: a call, or templates, `unique` and notes.
pub fn rewrite(src: &str) -> Result<Rewrite, LoadError> {
    let top = inner(parse(Rule::rewrite, "rewrite", src)?)
        .next()
        .expect("a rewrite holds a value");
    if top.as_rule() == Rule::expr {
        return Ok(Rewrite::Expr(expr(top)));
    }
    let (mut append, mut templates, mut unique, mut notes) = (false, Vec::new(), None, Vec::new());
    for p in inner(top) {
        match p.as_rule() {
            Rule::append => {
                append = true;
                templates.extend(inner(p).map(template));
            }
            Rule::unique => unique = inner(p).next().map(pattern),
            Rule::note => notes.push(note(p)),
            _ => templates.push(template(p)),
        }
    }
    Ok(Rewrite::Build {
        append,
        templates,
        unique,
        notes,
    })
}

pub fn template_of(src: &str) -> Result<Template, LoadError> {
    let top = parse(Rule::template, "template", src)?;
    Ok(template(inner(top).next().expect("a template")))
}

pub fn expression(src: &str) -> Result<Line, LoadError> {
    let top = parse(Rule::value, "expression", src)?;
    Ok(Line {
        src: src.to_owned(),
        expr: expr(inner(top).next().expect("an expression")),
    })
}

/// `name(a, b)`: the name and its parameters.
pub fn head(src: &str) -> Result<(String, Vec<String>), LoadError> {
    let mut parts = inner(parse(Rule::head, "head", src)?);
    let name = text(parts.next());
    let params = parts
        .filter(|p| p.as_rule() == Rule::param)
        .map(|p| text(inner(p).next()))
        .collect();
    Ok((name, params))
}

/// `mod.module.function` or a definition's name.
pub fn function(src: &str) -> Result<(Option<String>, String), LoadError> {
    let p = inner(parse(Rule::function, "function", src)?)
        .next()
        .expect("a function");
    Ok(path(p))
}

/// A pair's parts, without the closing parentheses the grammar names for errors.
fn inner(p: P<'_>) -> impl Iterator<Item = P<'_>> {
    p.into_inner()
        .filter(|p| !matches!(p.as_rule(), Rule::close | Rule::colon | Rule::quote_end))
}

fn text(p: Option<P<'_>>) -> String {
    p.expect("the grammar puts a name here").as_str().to_owned()
}

fn quoted(p: P<'_>) -> String {
    inner(p)
        .next()
        .map_or_else(String::new, |c| c.as_str().to_owned())
}

fn kind(p: P<'_>) -> Kind {
    match p.as_rule() {
        Rule::quoted => Kind::Quoted(quoted(p)),
        Rule::data => Kind::Data(text(inner(p).next())),
        _ => Kind::Name(p.as_str().to_owned()),
    }
}

fn test(p: P<'_>) -> Test {
    let mut negate = false;
    let mut kinds = Vec::new();
    for p in inner(p) {
        match p.as_rule() {
            Rule::negated => negate = true,
            _ => kinds.push(kind(p)),
        }
    }
    Test { negate, kinds }
}

fn pattern(p: P<'_>) -> Pattern {
    let at = p.as_rule();
    let mut parts = inner(p).peekable();
    match at {
        Rule::index_text => pattern(parts.next().expect("a pattern")),
        Rule::p_node => {
            let kind = kind(parts.next().expect("a node has a kind"));
            let optional = parts.next_if(|p| p.as_rule() == Rule::optional).is_some();
            let items = parts.map(item).collect();
            Pattern::Node {
                kind,
                optional,
                items,
            }
        }
        Rule::p_not => Pattern::Not(Box::new(pattern(parts.next().expect("an element")))),
        Rule::p_desc => {
            let stop = parts.next_if(|p| p.as_rule() == Rule::test).map(test);
            let inner = Box::new(pattern(parts.next().expect("an element")));
            Pattern::Desc { stop, inner }
        }
        Rule::p_var => Pattern::Var {
            name: text(parts.next()),
            test: parts.next().map(test),
        },
        Rule::p_cap => {
            let name = text(parts.next());
            let optional = parts.next_if(|p| p.as_rule() == Rule::optional).is_some();
            let (mut test_of, mut guard) = (None, None);
            match parts.next() {
                Some(p) if p.as_rule() == Rule::test => test_of = Some(test(p)),
                Some(p) => guard = Some(Box::new(pattern(p))),
                None => {}
            }
            Pattern::Cap {
                name,
                optional,
                test: test_of,
                guard,
            }
        }
        other => unreachable!("{other:?} is not a pattern"),
    }
}

fn item(p: P<'_>) -> Item {
    match p.as_rule() {
        Rule::p_flag => {
            let mut parts = inner(p).peekable();
            let absent = parts.next_if(|p| p.as_rule() == Rule::negated).is_some();
            Item::Flag {
                name: text(parts.next()),
                absent,
            }
        }
        Rule::text_prefix => Item::Text(Text::Prefix(quoted(p))),
        Rule::text_regex => Item::Text(Text::Regex(text(inner(p).next()))),
        Rule::quoted => Item::Text(Text::Literal(quoted(p))),
        Rule::data => Item::Text(Text::Data(text(inner(p).next()))),
        Rule::p_field => {
            let mut parts = inner(p).peekable();
            let field = text(parts.next());
            let optional = parts.next_if(|p| p.as_rule() == Rule::optional).is_some();
            Item::Kid {
                field: Some(field),
                optional,
                pattern: pattern(parts.next().expect("a field holds an element")),
            }
        }
        _ => Item::Kid {
            field: None,
            optional: false,
            pattern: pattern(p),
        },
    }
}

fn rekind(p: Option<P<'_>>) -> Option<Rekind> {
    let mut parts = p?.into_inner().peekable();
    let leaf = parts.next_if(|p| p.as_rule() == Rule::leaf).is_some();
    Some(Rekind {
        kind: text(parts.next()),
        leaf,
    })
}

fn offset(p: &P<'_>) -> At {
    At(p.as_span().start())
}

fn template(p: P<'_>) -> Template {
    let (rule, at) = (p.as_rule(), offset(&p));
    let mut parts = inner(p).peekable();
    match rule {
        Rule::t_node => {
            let kind = parts.next().expect("a node has a kind");
            let kind = match kind.as_rule() {
                Rule::quoted => quoted(kind),
                _ => kind.as_str().to_owned(),
            };
            let optional = parts.next_if(|p| p.as_rule() == Rule::optional).is_some();
            let items = parts
                .map(|p| match p.as_rule() {
                    Rule::quoted => TemplateItem::Literal(quoted(p)),
                    Rule::t_text => {
                        let at = offset(&p);
                        let mut parts = inner(p);
                        let name = text(parts.next());
                        let head = Expr::Capture(name.clone(), at);
                        let expr = parts.fold(head, |piped, p| piped_call(piped, p));
                        TemplateItem::Text { name, at, expr }
                    }
                    Rule::t_field => {
                        let mut parts = inner(p);
                        let field = text(parts.next());
                        TemplateItem::Kid {
                            field: Some(field),
                            template: template(parts.next().expect("a field holds an element")),
                        }
                    }
                    _ => TemplateItem::Kid {
                        field: None,
                        template: template(p),
                    },
                })
                .collect();
            Template::Node {
                kind,
                at,
                optional,
                items,
            }
        }
        Rule::t_var => {
            let name = text(parts.next());
            let test = parts.next_if(|p| p.as_rule() == Rule::test).map(test);
            Template::Var {
                name,
                at,
                test,
                rekind: rekind(parts.next()),
            }
        }
        Rule::t_cap => Template::Cap {
            name: text(parts.next()),
            at,
            rekind: rekind(parts.next()),
        },
        Rule::t_spread => Template::Spread {
            name: text(parts.next()),
            at,
            kids: parts.map(template).collect(),
        },
        Rule::t_shape => Template::Shape {
            name: text(parts.next()),
            at,
            args: parts
                .map(|a| {
                    let mut parts = inner(a).peekable();
                    let variadic = parts.next_if(|p| p.as_rule() == Rule::variadic).is_some();
                    ShapeArg {
                        name: text(parts.next()),
                        variadic,
                    }
                })
                .collect(),
        },
        other => unreachable!("{other:?} is not a template"),
    }
}

fn note(p: P<'_>) -> Note {
    let mut parts = inner(p);
    let key = text(parts.next());
    let (mut on, mut value) = (None, None);
    for p in parts {
        match p.as_rule() {
            Rule::kind => on = Some(p.as_str().to_owned()),
            Rule::expr => value = Some(NoteValue::Expr(expr(p))),
            _ => value = Some(NoteValue::Text(p.as_str().trim_matches('\'').to_owned())),
        }
    }
    Note {
        key,
        on,
        value: value.expect("a note has a value"),
    }
}

fn expr(p: P<'_>) -> Expr {
    let mut pipes = inner(p).map(pipe);
    let first = pipes.next().expect("an expression has a term");
    pipes.fold(first, |a, b| Expr::Or(Box::new(a), Box::new(b)))
}

fn pipe(p: P<'_>) -> Expr {
    let mut parts = inner(p);
    let head = term(parts.next().expect("a pipe starts with a term"));
    parts.fold(head, piped_call)
}

fn piped_call(piped: Expr, p: P<'_>) -> Expr {
    match call(p) {
        Expr::Call(c) => Expr::Call(Call {
            piped: Some(Box::new(piped)),
            ..c
        }),
        _ => unreachable!("a call parses to a call"),
    }
}

fn term(p: P<'_>) -> Expr {
    let at = offset(&p);
    match p.as_rule() {
        Rule::expr => expr(p),
        Rule::capture => {
            let s = p.as_str();
            let name = s.find(|c: char| c != '@' && c != '$').unwrap_or(s.len());
            Expr::Capture(s[name..].to_owned(), at)
        }
        Rule::data => Expr::Data(text(inner(p).next()), at),
        Rule::quoted => Expr::Str(quoted(p)),
        Rule::literal => match p.as_str() {
            "true" => Expr::Bool(true),
            "false" => Expr::Bool(false),
            "opaque" => Expr::Opaque,
            _ => Expr::None,
        },
        Rule::number => p
            .as_str()
            .parse()
            .map_or_else(|_| Expr::Name(p.as_str().to_owned(), at), Expr::Num),
        Rule::call => call(p),
        _ => Expr::Name(p.as_str().to_owned(), at),
    }
}

fn path(p: P<'_>) -> (Option<String>, String) {
    match p.as_rule() {
        Rule::module_path => {
            let mut parts = inner(p);
            (Some(text(parts.next())), text(parts.next()))
        }
        _ => (None, p.as_str().to_owned()),
    }
}

fn call(p: P<'_>) -> Expr {
    let at = offset(&p);
    let mut parts = inner(p);
    let (module, name) = path(parts.next().expect("a call names a function"));
    let args = parts.map(arg).collect();
    Expr::Call(Call {
        at,
        module,
        name,
        piped: None,
        args,
    })
}

fn arg(p: P<'_>) -> Arg {
    match p.as_rule() {
        Rule::lambda | Rule::named => {
            let lambda = p.as_rule() == Rule::lambda;
            let mut parts = inner(p);
            let name = text(parts.next());
            let body = expr(parts.next().expect("a body"));
            match lambda {
                true => Arg::Lambda(name, body),
                false => Arg::Named(name, body),
            }
        }
        Rule::index => {
            let mut parts = inner(p);
            let at = parts.next().expect("an index has a pattern");
            let text = at.as_str().to_owned();
            let pattern = pattern(at);
            let key_text = parts.next().map(|k| k.as_str().trim().to_owned());
            // Parsed again on its own, so its offsets index the key as the label shows it.
            let key = key_text
                .as_deref()
                .map(|k| expression(k).expect("the key parsed once").expr);
            Arg::Index(Index {
                pattern,
                key,
                label: (text, key_text),
            })
        }
        _ => Arg::Expr(expr(p)),
    }
}
