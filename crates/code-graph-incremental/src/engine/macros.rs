macro_rules! function {
    (
        $kind:ident, $name:literal, [$($arg:ident),*],
        $body:expr
    ) => {
        $crate::engine::Function {
            name: $name,
            sig: &[$(function!(@arg $arg)),*],
            kind: $crate::engine::Kind::$kind,
            call: $body,
        }
    };
    (@arg one) => { $crate::engine::Arg::One };
    (@arg set) => { $crate::engine::Arg::Set };
    (@arg edge) => { $crate::engine::Arg::Edge };
    (@arg edge_key) => { $crate::engine::Arg::EdgeKey };
    (@arg region) => { $crate::engine::Arg::Region };
    (@arg pattern) => { $crate::engine::Arg::Pattern };
    (@arg rest) => { $crate::engine::Arg::Rest };
    (@arg shape) => { $crate::engine::Arg::Shape };
}
pub(crate) use function;
