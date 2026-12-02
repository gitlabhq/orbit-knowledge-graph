use super::*;
use crate::Error;
use crate::intern::Symbols;

/// An expression on a capture, as `$X|f|g`.
fn show(e: &crate::spec::Expr) -> String {
    use crate::spec::Expr;
    match e {
        Expr::Capture(name, _) => format!("${name}"),
        Expr::Call(call) => match &call.piped {
            Some(piped) => format!("{}|{}", show(piped), call.name),
            None => call.name.clone(),
        },
        other => format!("{other:?}"),
    }
}

#[test]
fn template_texts_are_indexed_in_source_order() {
    let symbols = Symbols::default();
    let mut slots = Slots::new();
    slots.slot("A");
    let spec =
        crate::syntax::template_of("(a (b @$A|f) $A { (c @$ROOT) } (d \"x\" (e @$A)))").unwrap();
    let tp: Tpl<String> = template(&spec, &slots, &symbols, &Default::default(), &mut |e| {
        Ok::<_, Error>(show(e))
    })
    .unwrap();
    assert_eq!(tp.texts(), ["$A|f", "$ROOT", "$A"]);
}
