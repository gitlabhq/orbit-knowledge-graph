use crate::intern::Lang;

#[derive(Clone, Copy)]
pub struct ReservedTags {
    pub callable: u32,
    pub value: u32,
    pub declares_type: u32,
    pub non_callable: u32,
    pub type_only: u32,
    pub scoped: u32,
    pub hoisted: u32,
    pub exports: u32,
    pub resolved_source: u32,
    pub original_source_path: u32,
    pub alias_scope: u32,
    pub source_root_anchored: u32,
    pub visible_from: u32,
    pub implicit_self: u32,
    pub explicit_self: u32,
    pub lexical_scope: u32,
}

impl ReservedTags {
    pub fn new(lang: &Lang) -> Self {
        let k = |s| lang.syms.intern(s);
        Self {
            callable: k("callable"),
            value: k("value"),
            declares_type: k("declares_type"),
            non_callable: k("non_callable"),
            type_only: k("type_only"),
            scoped: k("scoped"),
            hoisted: k("hoisted"),
            exports: k("exports"),
            resolved_source: k("resolved_source"),
            original_source_path: k("original_source_path"),
            alias_scope: k("alias_scope"),
            source_root_anchored: k("source_root_anchored"),
            visible_from: k("visible_from"),
            implicit_self: k("implicit_self"),
            explicit_self: k("explicit_self"),
            lexical_scope: k("lexical_scope"),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn engine_interns_tag_keys_only_here() {
        for (name, src) in [
            ("linker.rs", include_str!("../linker.rs")),
            ("resolver.rs", include_str!("../resolver.rs")),
            ("tree/semantic.rs", include_str!("../tree/semantic.rs")),
        ] {
            for (i, line) in src.lines().enumerate() {
                assert!(
                    !line.contains("syms.intern(\""),
                    "{name}:{}: engine-read tag keys belong in tags.rs",
                    i + 1
                );
            }
        }
    }
}
