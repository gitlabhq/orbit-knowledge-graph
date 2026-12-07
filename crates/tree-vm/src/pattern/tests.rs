use super::*;
use crate::base::error::Error;
use crate::syntax::parse::{Rule, parse, text};
use crate::tree::symbols::Symbols;

#[test]
fn template_texts_are_indexed_in_source_order() {
    let symbols = Symbols::default();
    let mut slots = Slots::new();
    slots.slot("A");
    let spec = parse(
        Rule::template,
        "template",
        "(a (b @$A|f) $A { (c @$ROOT) } (d \"x\" (e @$A)))",
        None,
    )
    .unwrap();
    let shapes = Default::default();
    let (tp, _): (Tpl<String>, _) = template(spec.top(), &slots, &symbols, &shapes, &mut |n, _| {
        Ok::<_, Error>(text(n).to_owned())
    })
    .unwrap()
    .unwrap();
    assert_eq!(tp.texts(), ["@$A|f", "@$ROOT", "@$A"]);
}
