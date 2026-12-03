use tree_vm::Function;
use tree_vm::Val;
use tree_vm::ext::{Cx, Module, Row, Vals, function};

pub struct Rows;

impl Module for Rows {
    const NAME: &'static str = "rows";
    type State = ();

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

static FUNCTIONS: &[Function<Rows>] = &[
    function!(reads [tree], writes [out], cache off, "row", [shape, set, rest], |cx, a| {
        write(cx, a);
        Vals::new()
    }),
];

fn write(cx: &mut Cx<'_, '_, Rows>, a: &[Vals]) {
    let (Some(at), Some(&Val::Sym(shape))) = (a[1].first().and_then(|v| v.loc()), a[0].first())
    else {
        return;
    };
    cx.emit(Row::new(
        shape,
        at,
        a[2..].iter().map(|v| v.first().copied()).collect(),
    ));
}
