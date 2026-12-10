macro_rules! roles {
    ($name:ident { $($role:ident = $kind:literal),* $(,)? }) => {
        #[derive(Clone, Copy, Default)]
        pub struct $name {
            $(pub $role: u32,)*
        }

        impl $name {
            pub(crate) fn bound() -> Self {
                Self { $($role: tree_vm_next::val::intern($kind),)* }
            }
        }
    };
}
