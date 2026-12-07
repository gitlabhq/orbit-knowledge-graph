#[macro_export]
macro_rules! function {
    (
        reads [$($read:ident),*], writes [$($write:ident),*],
        $name:literal, [$($arg:ident $(($with:expr))?),*],
        $body:expr
    ) => {
        $crate::Function {
            name: $name,
            sig: &[$($crate::function!(@arg $arg $($with)?)),*],
            reads: &[$($crate::function!(@access $read)),*],
            writes: &[$($crate::function!(@access $write)),*],
            call: $body,
        }
    };
    (@access tree) => { $crate::Access::Tree };
    (@access state) => { $crate::Access::State };
    (@access out) => { $crate::Access::Out };
    (@access caller) => { $crate::Access::Caller };
    (@arg one) => { $crate::Arg::One };
    (@arg set) => { $crate::Arg::Set };
    (@arg rest) => { $crate::Arg::Rest };
    (@arg edge) => { $crate::Arg::Edge };
    (@arg step) => { $crate::Arg::Step };
    (@arg region) => { $crate::Arg::Region };
    (@arg pattern) => { $crate::Arg::Pattern };
    (@arg members) => { $crate::Arg::Members };
    (@arg regex) => { $crate::Arg::Regex };
    (@arg number) => { $crate::Arg::Number };
    (@arg word) => { $crate::Arg::Word };
    (@arg by) => { $crate::Arg::By };
    (@arg lambda) => { $crate::Arg::Lambda };
    (@arg lazy) => { $crate::Arg::Lazy };
    (@arg opt) => { $crate::Arg::Optional };
    (@arg choice $with:expr) => { $crate::Arg::Choice($with) };
}
