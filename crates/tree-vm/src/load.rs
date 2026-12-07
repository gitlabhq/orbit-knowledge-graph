use std::sync::Arc;

use pest::Parser;
use pest::iterators::Pair;
use regex::Regex;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};

use crate::base::{Error, Val, intern};
use crate::eval::{Body, Call, Case, Define, Expr};
use crate::term::{Elem, Head, Item, Quant, Text, root_path};

#[derive(pest_derive::Parser)]
#[grammar = "rules.pest"]
struct Rules;

#[derive(Debug, Clone)]
pub enum Y {
    Str(String),
    List(Vec<Y>),
    Map(Vec<(String, Y)>),
}

impl Y {
    pub fn get(&self, k: &str) -> Option<&Y> {
        match self {
            Y::Map(m) => m.iter().find(|e| e.0 == k).map(|e| &e.1),
            _ => None,
        }
    }
    pub fn str(&self) -> &str {
        match self {
            Y::Str(s) => s,
            _ => "",
        }
    }
    pub fn list(&self) -> Vec<&Y> {
        match self {
            Y::List(l) => l.iter().collect(),
            Y::Str(_) => vec![self],
            _ => Vec::new(),
        }
    }
    pub fn map(&self) -> &[(String, Y)] {
        match self {
            Y::Map(m) => m,
            _ => &[],
        }
    }
    pub fn strs(&self) -> Vec<String> {
        self.list()
            .into_iter()
            .map(|y| y.str().to_owned())
            .collect()
    }
}

impl<'de> Deserialize<'de> for Y {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Y;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("yaml")
            }
            fn visit_str<E>(self, v: &str) -> Result<Y, E> {
                Ok(Y::Str(v.to_owned()))
            }
            fn visit_bool<E>(self, v: bool) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Y, E> {
                Ok(Y::Str(v.to_string()))
            }
            fn visit_unit<E>(self) -> Result<Y, E> {
                Ok(Y::Str("none".into()))
            }
            fn visit_none<E>(self) -> Result<Y, E> {
                Ok(Y::Str("none".into()))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Y, A::Error> {
                let mut out = Vec::new();
                while let Some(x) = a.next_element()? {
                    out.push(x);
                }
                Ok(Y::List(out))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Y, A::Error> {
                let mut out = Vec::new();
                while let Some((k, v)) = a.next_entry::<Y, Y>()? {
                    out.push((k.str().to_owned(), v));
                }
                Ok(Y::Map(out))
            }
        }
        d.deserialize_any(V)
    }
}

pub fn yaml(name: &str, text: &str) -> Result<Y, Error> {
    serde_saphyr::from_str(text).map_err(|e| Error::new("yaml", format!("{name}: {e}")))
}

fn fail(what: &str, src: &str, e: impl std::fmt::Display) -> Error {
    Error::new("rule", format!("{what} {src:?}: {e}"))
}

pub fn pattern(src: &str) -> Result<Elem, Error> {
    let mut p = Rules::parse(Rule::pattern, src).map_err(|e| fail("pattern", src, e))?;
    let alts: Vec<Elem> = p
        .next()
        .expect("pattern")
        .into_inner()
        .filter(|x| x.as_rule() == Rule::item)
        .map(|x| item(x).elem)
        .collect();
    Ok(one_or_alt(alts))
}

pub fn value(src: &str) -> Result<Expr, Error> {
    let mut p = Rules::parse(Rule::value, src).map_err(|e| fail("value", src, e))?;
    Ok(expr(
        p.next().expect("value").into_inner().next().expect("expr"),
    ))
}

pub fn sig(src: &str) -> Result<(bool, String, Vec<u32>), Error> {
    let mut p = Rules::parse(Rule::sig, src).map_err(|e| fail("signature", src, e))?;
    let (mut ov, mut name, mut params) = (false, String::new(), Vec::new());
    for x in p.next().expect("sig").into_inner() {
        match x.as_rule() {
            Rule::override_kw => ov = true,
            Rule::name => name = x.as_str().to_owned(),
            Rule::var => params.push(intern(&x.as_str()[1..])),
            _ => {}
        }
    }
    Ok((ov, name, params))
}

fn one_or_alt(mut v: Vec<Elem>) -> Elem {
    if v.len() == 1 {
        v.pop().expect("one")
    } else {
        Elem::Alt(v)
    }
}

fn unquote(s: &str) -> &str {
    &s[1..s.len() - 1]
}

fn term(p: Pair<'_, Rule>) -> Elem {
    one_or_alt(p.into_inner().map(node).collect())
}

fn node(p: Pair<'_, Rule>) -> Elem {
    let mut it = p.into_inner();
    let heads = it
        .next()
        .expect("head")
        .into_inner()
        .map(|h| match h.as_rule() {
            Rule::any => Head::Any,
            Rule::var | Rule::data => Head::Hole(sigil(h.as_str())),
            Rule::string => Head::Kind(intern(unquote(h.as_str()))),
            _ => match h.as_str() {
                "_" => Head::Any,
                "_*_named" => Head::Named,
                k => Head::Kind(intern(k)),
            },
        });
    let heads: Vec<Head> = heads.collect();
    let heads = if heads.iter().all(|h| matches!(h, Head::Any)) {
        vec![Head::Any]
    } else {
        heads
    };
    Elem::Node(heads, it.map(item).collect())
}

fn item(p: Pair<'_, Rule>) -> Item {
    let mut out = Item {
        neg: false,
        field: None,
        elem: Elem::Any,
        quant: Quant::One,
    };
    for x in p.into_inner() {
        match x.as_rule() {
            Rule::neg => out.neg = true,
            Rule::quant => {
                out.quant = if x.as_str() == "?" {
                    Quant::Opt
                } else {
                    Quant::Star
                }
            }
            Rule::field => {
                let mut f = x.into_inner();
                out.field = Some(intern(f.next().expect("name").as_str()));
                for y in f {
                    match y.as_rule() {
                        Rule::neg => out.neg = true,
                        _ => out.elem = elem(y),
                    }
                }
            }
            _ => out.elem = elem(x),
        }
    }
    out
}

fn rekind(p: Option<Pair<'_, Rule>>) -> Option<u32> {
    p.map(|r| intern(r.into_inner().next().expect("kind").as_str()))
}

fn text(p: Pair<'_, Rule>) -> Text {
    match p.as_rule() {
        Rule::string => Text::Lit(intern(unquote(p.as_str()))),
        Rule::regex => {
            let body = unquote(p.as_str()).replace("\\/", "/");
            Text::Re(Regex::new(&body).unwrap_or_else(|_| Regex::new("$^").expect("regex")))
        }
        Rule::data | Rule::var => Text::Hole(sigil(p.as_str())),
        Rule::splice => {
            let x = p.into_inner().next().expect("splice");
            match x.as_rule() {
                Rule::var => Text::Hole(sigil(x.as_str())),
                _ => Text::Hole(expr(x.into_inner().next().expect("expr"))),
            }
        }
        Rule::literal | Rule::number => Text::Lit(intern(p.as_str())),
        Rule::hole => Text::Hole(expr(p.into_inner().next().expect("expr"))),
        _ => Text::Lit(intern(p.as_str())),
    }
}

fn elem(p: Pair<'_, Rule>) -> Elem {
    match p.as_rule() {
        Rule::any => Elem::Any,
        Rule::term => term(p),
        Rule::text => Elem::Text(text(p.into_inner().next().expect("text"))),
        Rule::tag => {
            let mut it = p.into_inner();
            let k = intern(&it.next().expect("key").as_str()[1..]);
            Elem::Tag(k, it.next().map(text))
        }
        Rule::hole => {
            let mut it = p.into_inner();
            Elem::Hole(expr(it.next().expect("expr")), rekind(it.next()))
        }
        Rule::extend => {
            let mut it = p.into_inner();
            let open = it.next().expect("open").as_str();
            Elem::Extend(intern(&open[1..open.len() - 1]), it.map(item).collect())
        }
        Rule::capture => {
            let mut it = p.into_inner().peekable();
            let name = intern(&it.next().expect("var").as_str()[1..]);
            let mut test = None;
            let mut rk = None;
            for x in it {
                match x.as_rule() {
                    Rule::term => test = Some((false, Box::new(term(x)))),
                    Rule::neg_term => {
                        test = Some((true, Box::new(term(x.into_inner().next().expect("term")))))
                    }
                    Rule::rekind => rk = rekind(Some(x)),
                    _ => {}
                }
            }
            Elem::Capture(name, test, rk)
        }
        _ => Elem::Any,
    }
}

fn call_expr(path: &str, args: Vec<Expr>, named: Vec<(u32, Expr)>) -> Expr {
    Expr::Call(Arc::new(Call {
        f: intern(path),
        args,
        named,
    }))
}

fn sigil(s: &str) -> Expr {
    match s.split_at(1) {
        ("%", name) => call_expr("data", vec![Expr::Lit(Val::sym(name).one())], Vec::new()),
        (_, name) => Expr::Var(intern(name)),
    }
}

fn atom(p: Pair<'_, Rule>) -> Expr {
    match p.as_rule() {
        Rule::lambda => {
            let mut it = p.into_inner();
            let v = intern(&it.next().expect("var").as_str()[1..]);
            Expr::Lambda(v, Arc::new(expr(it.next().expect("body"))))
        }
        Rule::call => call(p, None),
        Rule::term => Expr::Term(Arc::new(term(p))),
        Rule::hole | Rule::extend => Expr::Term(Arc::new(elem(p))),
        Rule::var => Expr::Var(intern(&p.as_str()[1..])),
        Rule::data => call_expr(
            "data",
            vec![Expr::Lit(Val::sym(&p.as_str()[1..]).one())],
            Vec::new(),
        ),
        Rule::string => Expr::Lit(Val::sym(unquote(p.as_str())).one()),
        Rule::number => Expr::Lit(Val::Int(p.as_str().parse().unwrap_or(0)).one()),
        Rule::literal => match p.as_str() {
            "none" => Expr::Lit(Val::Stop.one()),
            s => Expr::Lit(Val::sym(s).one()),
        },
        _ => Expr::Lit(Val::sym(p.as_str()).one()),
    }
}

fn call(p: Pair<'_, Rule>, first: Option<Expr>) -> Expr {
    let mut it = p.into_inner();
    let path = it.next().expect("path").as_str().to_owned();
    let mut args: Vec<Expr> = first.into_iter().collect();
    let mut named = Vec::new();
    if let Some(a) = it.next() {
        for x in a.into_inner() {
            match x.as_rule() {
                Rule::named => {
                    let mut n = x.into_inner();
                    let k = intern(n.next().expect("name").as_str());
                    let v = n.next().expect("value");
                    let v = match bare(&v) {
                        Some(s) => Expr::Lit(Val::sym(&s).one()),
                        None => expr(v),
                    };
                    named.push((k, v));
                }
                _ => args.push(expr(x)),
            }
        }
    }
    call_expr(&path, args, named)
}

fn bare(p: &Pair<'_, Rule>) -> Option<String> {
    let s = p.as_str().trim();
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
        .then(|| s.to_owned())
        .filter(|s| {
            !matches!(s.as_str(), "none" | "true" | "false" | "opaque")
                && !s.chars().all(|c| c.is_ascii_digit())
        })
}

pub fn expr(p: Pair<'_, Rule>) -> Expr {
    let mut alts: Vec<Expr> = p
        .into_inner()
        .filter(|x| x.as_rule() == Rule::pipe)
        .map(pipe)
        .collect();
    if alts.len() == 1 {
        alts.pop().expect("one")
    } else {
        Expr::Or(alts)
    }
}

fn pipe(p: Pair<'_, Rule>) -> Expr {
    let mut it = p.into_inner();
    let mut acc = atom(it.next().expect("atom"));
    for c in it {
        acc = call(c, Some(acc));
    }
    acc
}

pub fn define(name: &str, params: Vec<u32>, body: &Y) -> Result<Define, Error> {
    let root = intern("ROOT");
    let body = match body {
        Y::Str(s) => Body::Expr(value(s)?),
        Y::Map(m) => Body::Cases(cases(m, root)?),
        Y::List(_) => Body::Cases(Vec::new()),
    };
    Ok(Define {
        name: name.to_owned(),
        params,
        body,
    })
}

pub fn cases(m: &[(String, Y)], root: u32) -> Result<Vec<Case>, Error> {
    m.iter()
        .map(|(k, v)| {
            let term = pattern(k)?;
            let (depth, kinds) = root_path(&term, root);
            Ok(Case {
                kinds,
                term,
                depth,
                body: value(v.str())?,
            })
        })
        .collect()
}
