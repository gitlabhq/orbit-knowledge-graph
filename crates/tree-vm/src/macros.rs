#[macro_export]
macro_rules! function {
    (
        $kind:ident, $name:literal, [$($arg:ident),*],
        $body:expr
    ) => {
        $crate::Function {
            name: $name,
            sig: &[$($crate::function!(@arg $arg)),*],
            kind: $crate::Kind::$kind,
            call: $body,
        }
    };
    (@arg one) => { $crate::Arg::One };
    (@arg set) => { $crate::Arg::Set };
    (@arg edge) => { $crate::Arg::Edge };
    (@arg edge_key) => { $crate::Arg::EdgeKey };
    (@arg region) => { $crate::Arg::Region };
    (@arg pattern) => { $crate::Arg::Pattern };
    (@arg rest) => { $crate::Arg::Rest };
    (@arg shape) => { $crate::Arg::Shape };
}
