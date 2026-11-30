use super::{FLAGS, KindFilter, Pat, Slots, Test, Text, Tpl, TplText};
use crate::engine::spec;
use crate::error::LoadError;
use crate::intern::Lang;

type R<T> = Result<T, LoadError>;
pub type Data<'s> = &'s dyn Fn(&str) -> Option<Vec<String>>;

fn error(what: impl Into<String>) -> LoadError {
    LoadError(what.into())
}

/// A pattern over `lang`, adding its captures to `slots`; `data` gives each
/// `%name` its values.
pub fn pattern(spec: &spec::Pattern, slots: &mut Slots, lang: &Lang, data: Data) -> R<Pat> {
    match spec {
        spec::Pattern::Node { .. } | spec::Pattern::Cap { .. } => {
            Patterns { slots, lang, data }.element(spec, 0)
        }
        _ => Err(error("a pattern starts with a node or a capture")),
    }
}

/// A template over the captures of `slots`; `text` compiles each text expression.
pub fn template<T>(
    spec: &spec::Template,
    slots: &Slots,
    lang: &Lang,
    text: &mut dyn FnMut(&spec::Expr) -> R<T>,
) -> R<Tpl<T>> {
    Templates {
        slots,
        lang,
        text,
        texts: 0,
    }
    .element(spec, 0)
}

fn data_values(data: Data, name: &str) -> R<Vec<String>> {
    data(name).ok_or_else(|| error(format!("unknown data %{name}")))
}

fn test(spec: &spec::Test, lang: &Lang, data: Option<Data>) -> R<Test> {
    let (mut kinds, mut named) = (Vec::new(), false);
    for kind in &spec.kinds {
        match kind {
            spec::Kind::Data(name) => {
                let data = data.ok_or_else(|| error("data is not available here"))?;
                kinds.extend(data_values(data, name)?.iter().map(|k| lang.intern_kind(k)));
            }
            spec::Kind::Quoted(kind) => kinds.push(lang.intern_kind(kind)),
            spec::Kind::Name(kind) if kind == "_*_named" => named = true,
            spec::Kind::Name(kind) => kinds.push(lang.intern_kind(kind)),
        }
    }
    let kinds = match kinds.is_empty() && !spec.negate {
        true => KindFilter::any(),
        false => KindFilter {
            kinds,
            negate: spec.negate,
        },
    };
    Ok(Test { kinds, named })
}

struct Patterns<'s> {
    slots: &'s mut Slots,
    lang: &'s Lang,
    data: Data<'s>,
}

impl Patterns<'_> {
    fn element(&mut self, spec: &spec::Pattern, field: u16) -> R<Pat> {
        Ok(match spec {
            spec::Pattern::Node {
                kind,
                optional,
                items,
            } => self.node(kind, *optional, items, field)?,
            spec::Pattern::Not(inner) => Pat::Not(Box::new(self.element(inner, field)?)),
            spec::Pattern::Desc { stop, inner } => {
                let stop = match stop {
                    Some(stop) => test(stop, self.lang, Some(self.data))?.kinds,
                    None => KindFilter {
                        kinds: Vec::new(),
                        negate: false,
                    },
                };
                Pat::Desc(Box::new(self.element(inner, 0)?), stop)
            }
            spec::Pattern::Var { name, test: t } => {
                let slot = self.slots.slot(name);
                let test = self.test(slot, t.as_ref())?;
                Pat::Var { slot, field, test }
            }
            spec::Pattern::Cap {
                name,
                optional,
                test: t,
                guard,
            } => {
                let slot = self.slots.slot(name);
                let (test, guard) = match guard {
                    Some(g) => (Test::any(), Some(Box::new(self.element(g, 0)?))),
                    None => (self.test(slot, t.as_ref())?, None),
                };
                Pat::Cap {
                    slot,
                    field,
                    test,
                    guard,
                    optional: *optional,
                }
            }
        })
    }

    fn test(&mut self, slot: u16, spec: Option<&spec::Test>) -> R<Test> {
        let Some(spec) = spec else {
            return Ok(Test::any());
        };
        let test = test(spec, self.lang, Some(self.data))?;
        self.slots.set_filter(slot, test.kinds.clone());
        Ok(test)
    }

    fn node(
        &mut self,
        kind: &spec::Kind,
        optional: bool,
        items: &[spec::Item],
        field: u16,
    ) -> R<Pat> {
        let lang = self.lang;
        let mut param = None;
        let kind = match kind {
            spec::Kind::Quoted(kind) => KindFilter::one(lang.intern_kind(kind)),
            spec::Kind::Data(name) => KindFilter {
                kinds: data_values(self.data, name)?
                    .iter()
                    .map(|k| lang.intern_kind(k))
                    .collect(),
                negate: false,
            },
            spec::Kind::Name(name) if name == "_" => KindFilter::any(),
            spec::Kind::Name(name) if is_param(name) && self.slots.get(name).is_some() => {
                param = self.slots.get(name);
                KindFilter::any()
            }
            spec::Kind::Name(kind) => KindFilter::one(lang.intern_kind(kind)),
        };
        let (mut text, mut kids, mut tags) = (Text::Any, Vec::new(), Vec::new());
        let (mut flags, mut unflags) = (0u8, 0u8);
        for item in items {
            match item {
                spec::Item::Flag { name, absent } => {
                    match (FLAGS.iter().position(|f| f == name), absent) {
                        (Some(bit), false) => flags |= 1 << bit,
                        (Some(bit), true) => unflags |= 1 << bit,
                        (None, _) => tags.push((lang.syms.intern(name), !absent)),
                    }
                }
                spec::Item::Text(spec::Text::Literal(lit)) => {
                    text = Text::Syms([lang.syms.intern(lit)].into());
                }
                spec::Item::Text(spec::Text::Prefix(prefix)) => {
                    text = Text::Prefix(prefix.as_str().into());
                }
                spec::Item::Text(spec::Text::Regex(re)) => {
                    text = Text::Regex(regex::Regex::new(re)?)
                }
                spec::Item::Text(spec::Text::Data(name)) => {
                    let syms = data_values(self.data, name)?;
                    text = Text::Syms(syms.iter().map(|s| lang.syms.intern(s)).collect());
                }
                spec::Item::Kid {
                    field,
                    optional,
                    pattern,
                } => {
                    let field = field.as_ref().map_or(0, |f| lang.intern_field(f));
                    let mut kid = self.element(pattern, field)?;
                    if *optional {
                        match &mut kid {
                            Pat::Node { optional, .. } | Pat::Cap { optional, .. } => {
                                *optional = true
                            }
                            _ => return Err(error("only a node or a capture can be optional")),
                        }
                    }
                    kids.push(kid);
                }
            }
        }
        Ok(Pat::Node {
            kind,
            param,
            field,
            text,
            tags: tags.into(),
            flags,
            unflags,
            kids: kids.into(),
            optional,
        })
    }
}

struct Templates<'s, T> {
    slots: &'s Slots,
    lang: &'s Lang,
    text: &'s mut dyn FnMut(&spec::Expr) -> R<T>,
    texts: usize,
}

impl<T> Templates<'_, T> {
    fn slot(&self, name: &str) -> R<u16> {
        self.slots
            .get(name)
            .ok_or_else(|| error(format!("unknown capture ${name}")))
    }

    fn element(&mut self, spec: &spec::Template, field: u16) -> R<Tpl<T>> {
        let lang = self.lang;
        Ok(match spec {
            spec::Template::Node {
                kind,
                optional,
                items,
            } => self.node(kind, *optional, items, field)?,
            spec::Template::Var {
                name,
                test: t,
                rekind,
            } => {
                let slot = self.slot(name)?;
                let test = match t {
                    Some(t) => test(t, lang, None)?,
                    None => Test::any(),
                };
                Tpl::Var {
                    slot,
                    test,
                    rekind: rekind.as_ref().map(|r| lang.intern_kind(&r.kind)),
                    leaf: rekind.as_ref().is_some_and(|r| r.leaf),
                }
            }
            spec::Template::Cap { name, rekind } => {
                let slot = self.slot(name)?;
                if rekind.as_ref().is_some_and(|r| r.leaf) {
                    return Err(error("`=>` needs a variadic"));
                }
                Tpl::Cap {
                    slot,
                    field,
                    rekind: rekind.as_ref().map(|r| lang.intern_kind(&r.kind)),
                }
            }
            spec::Template::Spread { name, kids } => Tpl::Spread {
                slot: self.slot(name)?,
                kids: kids
                    .iter()
                    .map(|k| self.element(k, 0))
                    .collect::<R<Vec<_>>>()?
                    .into(),
            },
            spec::Template::Shape { name, .. } => {
                return Err(error(format!("unknown shape %{name}")));
            }
        })
    }

    fn node(
        &mut self,
        kind: &str,
        optional: bool,
        items: &[spec::TemplateItem],
        field: u16,
    ) -> R<Tpl<T>> {
        let lang = self.lang;
        let kind = lang.intern_kind(kind);
        let (mut text, mut kids) = (TplText::None, Vec::new());
        for item in items {
            match item {
                spec::TemplateItem::Literal(_) | spec::TemplateItem::Text { .. }
                    if !matches!(text, TplText::None) =>
                {
                    return Err(error("a node has one text"));
                }
                spec::TemplateItem::Literal(lit) => text = TplText::Lit(lang.syms.intern(lit)),
                spec::TemplateItem::Text { name, expr } => {
                    let slot = self.slot(name)?;
                    text = TplText::Expr {
                        slot,
                        index: self.texts,
                        expr: (self.text)(expr)?,
                    };
                    self.texts += 1;
                }
                spec::TemplateItem::Kid { field, template } => {
                    let field = field.as_ref().map_or(0, |f| lang.intern_field(f));
                    kids.push(self.element(template, field)?);
                }
            }
        }
        let labelled = match text {
            TplText::Expr { slot, .. } => kids
                .iter()
                .any(|kid| matches!(kid, Tpl::Cap { slot: s, .. } if *s == slot)),
            _ => false,
        };
        Ok(Tpl::Node {
            kind,
            field,
            text,
            kids: kids.into(),
            optional,
            labelled,
        })
    }
}

/// Whether a kind name is a definition parameter: written in capitals.
fn is_param(name: &str) -> bool {
    name.bytes()
        .all(|b| b.is_ascii_uppercase() || b == b'_' || b.is_ascii_digit())
}
