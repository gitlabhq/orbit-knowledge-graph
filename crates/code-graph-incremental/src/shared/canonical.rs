use strum::EnumProperty;

use crate::tree::Cursor;

pub const CANONICAL_BASE: u16 = 0xE000;

#[repr(u16)]
#[derive(
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    strum::EnumIter,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumProperty,
    strum::FromRepr,
)]
pub enum Canonical {
    #[strum(serialize = "__def")]
    Def = CANONICAL_BASE,
    #[strum(serialize = "__defname")]
    DefName,
    #[strum(serialize = "__ssa_return_type")]
    SsaReturnType,
    #[strum(serialize = "__supertype")]
    SuperType,
    #[strum(serialize = "__decorator")]
    Decorator,
    #[strum(serialize = "__callable")]
    Callable,
    #[strum(serialize = "__visibility")]
    Visibility,
    #[strum(serialize = "__import")]
    Import,
    #[strum(serialize = "__import_type")]
    ImportType,
    #[strum(serialize = "__source")]
    Source,
    #[strum(serialize = "__source_path")]
    SourcePath,
    #[strum(serialize = "__name")]
    Name,
    #[strum(serialize = "__alias")]
    Alias,
    #[strum(serialize = "__call", props(value = "true"))]
    Call,
    #[strum(serialize = "__callee")]
    Callee,
    #[strum(serialize = "__args")]
    Args,
    #[strum(serialize = "__member", props(value = "true"))]
    Member,
    #[strum(serialize = "__object")]
    Object,
    #[strum(serialize = "__type")]
    Type,
    #[strum(serialize = "__ivar", props(value = "true"))]
    Ivar,
    #[strum(serialize = "__binding")]
    Binding,
    #[strum(serialize = "__rhs")]
    Rhs,
    #[strum(serialize = "__ssa_branch")]
    SsaBranch,
    #[strum(serialize = "__ssa_arm")]
    SsaArm,
    #[strum(serialize = "__ssa_loop")]
    SsaLoop,
    #[strum(serialize = "__ssa_return")]
    SsaReturn,
    #[strum(serialize = "__ssa_typed")]
    SsaTyped,

    #[strum(serialize = "__module_export")]
    ModuleExport,
    #[strum(serialize = "__default_export")]
    DefaultExport,

    #[strum(serialize = "__obj", props(value = "true", opaque = "true"))]
    Obj,
    #[strum(serialize = "__arr", props(value = "true", opaque = "true"))]
    Arr,
    #[strum(serialize = "__field")]
    ConfigField,
    #[strum(serialize = "__str")]
    Str,
    #[strum(serialize = "__num")]
    ConfigNum,
    #[strum(serialize = "__bool")]
    ConfigBool,

    #[strum(serialize = "__unknown")]
    Unknown,
    #[strum(serialize = "__source_file")]
    SourceFile,

    #[strum(serialize = "__root")]
    Root,
    #[strum(serialize = "__dir")]
    Dir,
    #[strum(serialize = "__file")]
    File,
    #[strum(serialize = "__package")]
    Package,
    #[strum(serialize = "__source_root")]
    SourceRoot,

    #[strum(
        serialize = "__function",
        props(def_type = "true", display = "Function")
    )]
    Function,
    #[strum(serialize = "__method", props(def_type = "true", display = "Method"))]
    Method,
    #[strum(serialize = "__class", props(def_type = "true", display = "Class"))]
    Class,
    #[strum(serialize = "__struct", props(def_type = "true", display = "Struct"))]
    Struct,
    #[strum(serialize = "__impl", props(def_type = "true", display = "Impl"))]
    ImplBlock,
    #[strum(serialize = "__trait", props(def_type = "true", display = "Trait"))]
    Trait,
    #[strum(
        serialize = "__interface",
        props(def_type = "true", display = "Interface")
    )]
    Interface,
    #[strum(serialize = "__enum", props(def_type = "true", display = "Enum"))]
    Enum,
    #[strum(
        serialize = "__variable",
        props(def_type = "true", display = "Variable")
    )]
    Variable,
    #[strum(
        serialize = "__constant",
        props(def_type = "true", display = "Constant")
    )]
    Constant,
    #[strum(
        serialize = "__static_constant",
        props(def_type = "true", display = "Static")
    )]
    StaticConstant,
    #[strum(
        serialize = "__type_alias",
        props(def_type = "true", display = "TypeAlias")
    )]
    TypeAlias,
    #[strum(
        serialize = "__property",
        props(def_type = "true", display = "Property")
    )]
    Property,
    #[strum(
        serialize = "__lambda",
        props(def_type = "true", display = "Lambda", value = "true", opaque = "true")
    )]
    Lambda,
    #[strum(serialize = "__field_def", props(def_type = "true", display = "Field"))]
    FieldDef,
    #[strum(
        serialize = "__enum_variant",
        props(def_type = "true", display = "EnumVariant")
    )]
    EnumVariant,
    #[strum(serialize = "__macro", props(def_type = "true", display = "Macro"))]
    Macro,

    #[strum(serialize = "__ssa_hint")]
    SsaHint,
    #[strum(serialize = "__destructure")]
    Destructure,
    #[strum(serialize = "__positional")]
    Positional,
    #[strum(serialize = "__scope")]
    Scope,
    #[strum(serialize = "__declaration")]
    Declaration,
    #[strum(serialize = "__dispatch")]
    Dispatch,
    #[strum(serialize = "__qualifier")]
    Qualifier,
    #[strum(serialize = "__section", props(def_type = "true", display = "Section"))]
    Section,
    #[strum(serialize = "__fqn_segment")]
    FqnSegment,
    #[strum(
        serialize = "__front_matter",
        props(def_type = "true", display = "FrontMatter")
    )]
    FrontMatter,
    #[strum(serialize = "__front_matter_name")]
    FrontMatterName,
    #[strum(serialize = "__front_matter_description")]
    FrontMatterDescription,
    #[strum(serialize = "__front_matter_license")]
    FrontMatterLicense,
    #[strum(serialize = "__front_matter_compatibility")]
    FrontMatterCompatibility,
    #[strum(serialize = "__front_matter_allowed_tools")]
    FrontMatterAllowedTools,
    #[strum(serialize = "__front_matter_metadata")]
    FrontMatterMetadata,
    #[strum(serialize = "__front_matter_title")]
    FrontMatterTitle,
    #[strum(serialize = "__front_matter_stage")]
    FrontMatterStage,
    #[strum(serialize = "__front_matter_group")]
    FrontMatterGroup,
    #[strum(serialize = "__front_matter_info")]
    FrontMatterInfo,
    #[strum(serialize = "__front_matter_version")]
    FrontMatterVersion,
    #[strum(serialize = "__front_matter_category")]
    FrontMatterCategory,
    #[strum(serialize = "__side_effect")]
    SideEffect,
    #[strum(serialize = "__link")]
    Link,
    #[strum(serialize = "__anchor")]
    Anchor,
    #[strum(
        serialize = "__agent_instructions",
        props(def_type = "true", display = "AgentInstructions")
    )]
    AgentInstructions,
    #[strum(serialize = "__skill", props(def_type = "true", display = "Skill"))]
    Skill,
    #[strum(serialize = "__memory", props(def_type = "true", display = "Memory"))]
    Memory,
    #[strum(serialize = "__import_tag")]
    ImportTag,
    #[strum(serialize = "__import_digest")]
    ImportDigest,
    #[strum(serialize = "__port", props(def_type = "true", display = "Port"))]
    Port,
    #[strum(
        serialize = "__entrypoint",
        props(def_type = "true", display = "Entrypoint")
    )]
    Entrypoint,
    #[strum(serialize = "__command", props(def_type = "true", display = "Command"))]
    Command,
}

impl From<Canonical> for u16 {
    fn from(ck: Canonical) -> u16 {
        ck as u16
    }
}

impl PartialEq<Canonical> for u16 {
    fn eq(&self, other: &Canonical) -> bool {
        *self == *other as u16
    }
}

pub fn is_canonical(kind: u16) -> bool {
    kind >= CANONICAL_BASE
}

impl Canonical {
    pub fn is_def_type(self) -> bool {
        self.get_str("def_type") == Some("true")
    }
    pub fn is_value(self) -> bool {
        self.get_str("value") == Some("true")
    }
    pub fn is_opaque_value(self) -> bool {
        self.get_str("opaque") == Some("true")
    }
    pub fn display_name(self) -> &'static str {
        self.get_str("display").unwrap_or("")
    }
}

pub fn def_type_of<S: crate::tree::Storage<Node = crate::tree::Node>>(
    cursor: Cursor<'_, S>,
) -> Option<Canonical> {
    cursor.children().find_map(|c| {
        let ck = Canonical::try_from_u16(c.kind())?;
        ck.is_def_type().then_some(ck)
    })
}

impl Canonical {
    pub fn try_from_u16(kind: u16) -> Option<Self> {
        Self::from_repr(kind)
    }
}

pub fn is_def_type_kind(kind: u16) -> bool {
    Canonical::try_from_u16(kind).is_some_and(|k| k.is_def_type())
}
