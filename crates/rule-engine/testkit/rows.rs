use rule_engine::{Cx, Function, Module, Row, Val, Vals, function};

pub struct Rows;

impl Module for Rows {
    const NAME: &'static str = "rows";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

static FUNCTIONS: &[Function<Rows>] = &[function!(Effect, "row", [shape, set, rest], |cx, a| {
    write(cx, a);
    Vals::new()
})];

fn write(cx: &mut Cx<'_, '_, Rows>, a: &[Vals]) {
    let (Some(at), Some(&Val::Sym(shape))) = (a[1].first().and_then(|v| v.loc()), a[0].first())
    else {
        return;
    };
    cx.emit_row(Row {
        shape: rule_engine::Id::new(shape),
        at,
        values: a[2..].iter().map(|v| v.first().copied()).collect(),
    });
}
