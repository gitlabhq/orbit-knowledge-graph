#[macro_export]
macro_rules! function {
    (
        reads [$($read:ident),*], writes [$($write:ident),*], cache $cache:ident,
        $name:literal, [$($arg:ident),*],
        $body:expr
    ) => {
        $crate::Function {
            name: $name,
            sig: &[$($crate::function!(@arg $arg)),*],
            reads: &[$($crate::function!(@access $read)),*],
            writes: &[$($crate::function!(@access $write)),*],
            cache: $crate::function!(@cache $cache),
            call: $body,
        }
    };
    (@access tree) => { $crate::Access::Tree };
    (@access state) => { $crate::Access::State };
    (@access out) => { $crate::Access::Out };
    (@cache on) => { true };
    (@cache off) => { false };
    (@arg one) => { $crate::Arg::One };
    (@arg set) => { $crate::Arg::Set };
    (@arg edge) => { $crate::Arg::Edge };
    (@arg edge_key) => { $crate::Arg::EdgeKey };
    (@arg region) => { $crate::Arg::Region };
    (@arg pattern) => { $crate::Arg::Pattern };
    (@arg rest) => { $crate::Arg::Rest };
    (@arg shape) => { $crate::Arg::Shape };
    (@arg regex) => { $crate::Arg::Regex };
}
