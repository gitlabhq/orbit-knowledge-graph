use crate::v2::config::Language;
use crate::v2::dsl::extractors::metadata;
use crate::v2::dsl::types::{self, *};
use crate::v2::types::{BindingKind, CanonicalImport, DefKind, ImportBindingKind, ImportMode};
use treesitter_visit::Axis::*;
use treesitter_visit::Match::*;
use treesitter_visit::extract::{Extract, child_of_kind, field, text};
use treesitter_visit::predicate::*;
use treesitter_visit::tree_sitter::StrDoc;
use treesitter_visit::{Node, SupportLang};

use crate::v2::linker::rules::{
    ImportStrategy, ImportedSymbolFallbackPolicy, ReceiverMode, ResolutionRules, ResolveStage,
    ResolverHooks,
};
use crate::v2::linker::{HasRules, ResolveSettings};

#[derive(Default)]
pub struct CSharpDsl;

type N<'a> = Node<'a, StrDoc<SupportLang>>;

fn csharp_super_types(node: &N<'_>) -> Vec<String> {
    let mut result = Vec::new();
    for child in node.children() {
        if child.kind() == "base_list" {
            for inner in child.children() {
                let ik = inner.kind();
                if ik == "identifier" || ik == "qualified_name" || ik == "generic_name" {
                    result.push(inner.text().to_string());
                }
            }
        }
    }
    result
}

impl DslLanguage for CSharpDsl {
    fn name() -> &'static str {
        "csharp"
    }

    fn language() -> Language {
        Language::CSharp
    }

    fn hooks() -> LanguageHooks {
        LanguageHooks {
            return_kinds: &["return_statement"],
            adopt_sibling_refs: &["attribute_list"],
            on_scope: Some(csharp_on_scope),
            on_import: Some(csharp_extract_alias_using),
            ..LanguageHooks::default()
        }
    }

    fn scopes() -> Vec<ScopeRule> {
        let class_meta = || metadata().super_types(csharp_super_types);

        vec![
            scope("namespace_declaration", "Namespace").def_kind(DefKind::Other),
            scope("class_declaration", "Class")
                .def_kind(DefKind::Class)
                .metadata(class_meta()),
            scope("struct_declaration", "Struct")
                .def_kind(DefKind::Class)
                .metadata(class_meta()),
            scope("record_declaration", "Record")
                .def_kind(DefKind::Class)
                .metadata(class_meta()),
            scope("enum_declaration", "Enum").def_kind(DefKind::Class),
            scope("interface_declaration", "Interface")
                .def_kind(DefKind::Interface)
                .metadata(class_meta()),
            scope("method_declaration", "Method")
                .def_kind(DefKind::Method)
                .metadata(metadata().return_type(field("returns"))),
            scope("constructor_declaration", "Constructor").def_kind(DefKind::Constructor),
            scope("property_declaration", "Property")
                .def_kind(DefKind::Property)
                .no_scope()
                .metadata(metadata().type_annotation(field("type"))),
            scope("field_declaration", "Constant")
                .def_kind(DefKind::Property)
                .no_scope()
                .when(has_child_text("const"))
                .name_from(
                    child_of_kind("variable_declaration")
                        .child_of_kind("variable_declarator")
                        .field("name"),
                )
                .metadata(
                    metadata().type_annotation(child_of_kind("variable_declaration").field("type")),
                ),
            scope("field_declaration", "Field")
                .def_kind(DefKind::Property)
                .no_scope()
                .when(!has_child_text("const"))
                .name_from(
                    child_of_kind("variable_declaration")
                        .child_of_kind("variable_declarator")
                        .field("name"),
                )
                .metadata(
                    metadata().type_annotation(child_of_kind("variable_declaration").field("type")),
                ),
            scope("event_field_declaration", "Event")
                .def_kind(DefKind::Property)
                .no_scope()
                .name_from(
                    child_of_kind("variable_declaration")
                        .child_of_kind("variable_declarator")
                        .field("name"),
                ),
            scope("enum_member_declaration", "EnumMember")
                .def_kind(DefKind::EnumEntry)
                .no_scope(),
            scope("lambda_expression", "Lambda")
                .def_kind(DefKind::Lambda)
                .no_scope()
                .name_from(field("parameters")),
        ]
    }

    fn refs() -> Vec<ReferenceRule> {
        vec![
            reference("invocation_expression")
                .name_from(field("function").field("name"))
                .when(has_descendant("member_access_expression"))
                .receiver_via(field("function").field("expression")),
            reference("invocation_expression")
                .name_from(field("function"))
                .when(!has_descendant("member_access_expression")),
            reference("member_access_expression")
                .name_from(field("name"))
                .receiver_via(field("expression"))
                .when(
                    (!parent_is("invocation_expression"))
                        .and(!parent_is("member_access_expression"))
                        .and(!(parent_is("assignment_expression").and(!has_named_prev_sibling())))
                        .and(!field_kind("expression", &["this"])),
                ),
            reference("object_creation_expression").name_from(field("type")),
            reference("type_identifier")
                .name_from(text())
                .when(!parent_is("object_creation_expression")),
            reference("is_pattern_expression").name_from(field("pattern")),
            reference("attribute").name_from(field("name")),
        ]
    }

    fn imports() -> Vec<ImportRule> {
        fn csharp_import_classify(node: &N<'_>) -> &'static str {
            let text = node.text().to_string();
            if text.contains("static") {
                "StaticImport"
            } else if text.contains('=') {
                "AliasedImport"
            } else {
                "WildcardImport"
            }
        }

        vec![
            import("using_directive")
                .path_from(Extract::one(
                    Child,
                    AnyKind(&["qualified_name", "identifier"]),
                ))
                .alias_from(field("name"))
                .classify(csharp_import_classify)
                .always_wildcard(),
        ]
    }

    fn chain_config() -> Option<ChainConfig> {
        Some(ChainConfig {
            ident_kinds: &["identifier"],
            this_kinds: &[],
            super_kinds: &[],
            field_access: vec![FieldAccessEntry {
                kind: "member_access_expression",
                object: field("expression"),
                member: field("name"),
            }],
            constructor: &[("object_creation_expression", "type")],
            qualified_type_kinds: &["qualified_name"],
        })
    }

    fn package_node() -> Option<(&'static str, Extract)> {
        None
    }

    fn bindings() -> Vec<BindingRule> {
        let skip = &[
            "int", "long", "short", "byte", "float", "double", "bool", "char", "void", "string",
            "object", "decimal", "var",
        ];
        let csharp_type = |rule: BindingRule| {
            rule.typed(
                vec![
                    Extract::one(Field("type"), Kind("qualified_name")),
                    field("type").child_of_kind("identifier"),
                    field("type"),
                ],
                skip,
            )
        };
        vec![
            csharp_type(
                binding("variable_declaration", BindingKind::Assignment)
                    .name_from_extract(child_of_kind("variable_declarator").field("name"))
                    .value_from_extract(child_of_kind("variable_declarator").nth(Child, Named, -1))
                    .instance_attrs(&["this."]),
            ),
            csharp_type(
                binding("property_declaration", BindingKind::Assignment)
                    .name_from(&["name"])
                    .no_value(),
            ),
            csharp_type(
                binding("parameter", BindingKind::Parameter)
                    .name_from(&["name"])
                    .no_value(),
            ),
            binding("foreach_statement", BindingKind::Assignment)
                .name_from(&["left"])
                .value_from("right"),
            binding("assignment_expression", BindingKind::Assignment)
                .name_from(&["left"])
                .value_from("right"),
            binding("catch_declaration", BindingKind::Parameter)
                .name_from(&["name"])
                .typed(vec![field("type")], skip)
                .no_value(),
        ]
    }

    fn branches() -> Vec<BranchRule> {
        vec![
            branch("if_statement")
                .branches(&["block", "else_clause"])
                .condition("condition")
                .catch_all("else_clause"),
            branch("try_statement").branches(&["block", "catch_clause", "finally_clause"]),
            branch("switch_statement").branches(&["switch_section"]),
            branch("conditional_expression")
                .branches(&["consequence", "alternative"])
                .catch_all("alternative"),
        ]
    }

    fn loops() -> Vec<LoopRule> {
        vec![
            loop_rule("for_statement"),
            loop_rule("while_statement"),
            loop_rule("foreach_statement").iter_over("right"),
            loop_rule("do_statement"),
        ]
    }

    fn ssa_config() -> types::SsaConfig {
        types::SsaConfig {
            self_names: &["this"],
            super_name: Some("base"),
            ..Default::default()
        }
    }
}

fn csharp_on_scope(
    node: &N<'_>,
    defs: &mut Vec<crate::v2::types::CanonicalDefinition>,
    scope_stack: &[std::sync::Arc<str>],
    sep: &'static str,
) -> bool {
    let nk = node.kind();
    if !matches!(nk.as_ref(), "field_declaration" | "event_field_declaration") {
        return false;
    }
    let Some(var_decl) = node
        .children()
        .find(|c| c.kind().as_ref() == "variable_declaration")
    else {
        return false;
    };
    let definition_type = defs.last().map_or("Field", |d| d.definition_type);
    let type_annotation = (nk.as_ref() == "field_declaration")
        .then(|| var_decl.field("type").map(|t| t.text().to_string()))
        .flatten();
    for declarator in var_decl
        .children()
        .filter(|c| c.kind().as_ref() == "variable_declarator")
        .skip(1)
    {
        let Some(name_node) = declarator.field("name") else {
            continue;
        };
        let name = name_node.text().to_string();
        let fqn = crate::v2::types::Fqn::from_scope(scope_stack, &name, sep);
        defs.push(crate::v2::types::CanonicalDefinition {
            definition_type,
            kind: DefKind::Property,
            name,
            fqn,
            range: crate::v2::dsl::utils::canonical_range(&crate::utils::node_to_range(
                &declarator,
            )),
            is_top_level: scope_stack.is_empty(),
            metadata: type_annotation.as_ref().map(|ta| {
                Box::new(crate::v2::types::DefinitionMetadata {
                    type_annotation: Some(ta.clone()),
                    ..Default::default()
                })
            }),
        });
    }
    false
}

fn csharp_extract_alias_using(node: &N<'_>, imports: &mut Vec<CanonicalImport>) -> bool {
    if node.kind().as_ref() != "using_directive" {
        return false;
    }

    let Some(alias_node) = node.field("name") else {
        return false;
    };
    let alias = alias_node.text().to_string();
    let target = node
        .children_matching(AnyKind(&[
            "qualified_name",
            "identifier",
            "generic_name",
            "alias_qualified_name",
        ]))
        .find(|child| child.range().start > alias_node.range().end)
        .map(|child| child.text().to_string());

    let Some(path) = target else {
        return true;
    };

    let name = path.rsplit('.').next().map(|seg| {
        let seg = seg.rsplit("::").next().unwrap_or(seg);
        seg.split('<').next().unwrap_or(seg).to_string()
    });

    imports.push(CanonicalImport {
        import_type: "AliasedImport",
        binding_kind: ImportBindingKind::Named,
        mode: ImportMode::Declarative,
        path,
        name,
        alias: Some(alias),
        scope_fqn: None,
        range: crate::v2::types::Range::empty(),
        is_type_only: false,
        wildcard: false,
        ..Default::default()
    });

    true
}

pub struct CSharpRules;

impl HasRules for CSharpRules {
    fn rules() -> ResolutionRules {
        let spec = CSharpDsl::spec();
        let scopes = ResolutionRules::derive_scopes(&spec);

        ResolutionRules::new(
            "csharp",
            scopes,
            spec,
            vec![
                ResolveStage::SSA,
                ResolveStage::ImportStrategies,
                ResolveStage::ImplicitMember,
            ],
            vec![
                ImportStrategy::ScopeFqnWalk,
                ImportStrategy::ExplicitImport,
                ImportStrategy::WildcardImport,
                ImportStrategy::SameFile,
            ],
            ReceiverMode::Keyword,
            ".",
            &["this"],
            Some("base"),
        )
        .with_hooks(ResolverHooks {
            imported_symbol_fallback: ImportedSymbolFallbackPolicy::ambient_wildcard(),
            excluded_ambient_imported_symbol_names: &["Read", "ReadLine", "Write", "WriteLine"],
            ..Default::default()
        })
        .with_settings(ResolveSettings::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::trace::Tracer;

    fn parse(
        code: &str,
    ) -> Result<crate::v2::dsl::engine::ParsedDefs, crate::v2::pipeline::PipelineError> {
        CSharpDsl::spec()
            .parse_full_collect(
                code.as_bytes(),
                "Test.cs",
                crate::v2::config::Language::CSharp,
                &Tracer::new(false),
                Default::default(),
            )
            .map(|r| crate::v2::dsl::engine::ParsedDefs {
                definitions: r.definitions,
                imports: r.imports,
            })
            .map_err(|e| {
                crate::v2::pipeline::PipelineError::parse(
                    "Test.cs",
                    format!("Parse error: {:?}", e),
                )
            })
    }

    #[test]
    fn class_with_methods() {
        let result = parse(
            "namespace MyApp {\n    public class Controller {\n        public void Index() {}\n        public string Get(int id) { return \"\"; }\n    }\n}\n",
        ).unwrap();
        let names: Vec<&str> = result.definitions.iter().map(|d| d.name.as_str()).collect();
        assert!(names.contains(&"MyApp"), "should have namespace");
        assert!(names.contains(&"Controller"), "should have class");
        assert!(names.contains(&"Index"), "should have method");
        assert!(names.contains(&"Get"), "should have method");
    }

    #[test]
    fn namespace_scoping() {
        let result = parse(
            "namespace Com.Example {\n    public class Service {\n        public void Run() {}\n    }\n}\n",
        ).unwrap();
        let service = result
            .definitions
            .iter()
            .find(|d| d.name == "Service")
            .unwrap();
        assert_eq!(service.fqn.to_string(), "Com.Example.Service");
    }

    #[test]
    fn struct_and_enum() {
        let result = parse(
            "public struct Point { public int X; public int Y; }\npublic enum Color { Red, Green, Blue }\n",
        ).unwrap();
        let names: Vec<&str> = result.definitions.iter().map(|d| d.name.as_str()).collect();
        assert!(names.contains(&"Point"));
        assert!(names.contains(&"Color"));
        assert!(names.contains(&"Red"));
    }

    #[test]
    fn interface_declaration() {
        let result = parse("public interface IService {\n    void Execute();\n}\n").unwrap();
        let iface = result
            .definitions
            .iter()
            .find(|d| d.name == "IService")
            .unwrap();
        assert_eq!(iface.kind, DefKind::Interface);
    }

    #[test]
    fn super_types_extracted() {
        let result = parse("public class Dog : Animal, IRunnable {\n}\n").unwrap();
        let dog = result.definitions.iter().find(|d| d.name == "Dog").unwrap();
        let meta = dog.metadata.as_ref().expect("Dog should have metadata");
        assert!(meta.super_types.contains(&"Animal".to_string()));
        assert!(meta.super_types.contains(&"IRunnable".to_string()));
    }

    #[test]
    fn imports_extracted() {
        let result =
            parse("using System;\nusing System.Collections.Generic;\n\npublic class Test {}\n")
                .unwrap();
        assert!(
            result.imports.len() >= 2,
            "Expected at least 2 imports, got {}",
            result.imports.len()
        );
        let paths: Vec<&str> = result.imports.iter().map(|i| i.path.as_str()).collect();
        assert!(
            paths.iter().any(|p| p.contains("System")),
            "should have System import"
        );
    }

    #[test]
    fn static_import_extracted() {
        let result = parse("using static System.Math;\n\npublic class Test {}\n").unwrap();
        assert!(!result.imports.is_empty(), "should extract static import");
    }

    #[test]
    fn property_and_field() {
        let result = parse(
            "public class Foo {\n    public int Count { get; set; }\n    private string _name;\n}\n",
        )
        .unwrap();
        let names: Vec<&str> = result.definitions.iter().map(|d| d.name.as_str()).collect();
        assert!(names.contains(&"Count"), "should have property");
        assert!(names.contains(&"_name"), "should have field");
    }

    #[test]
    fn const_and_field_definitions() {
        let result = parse(
            "namespace App {\n    public class Config {\n        public const string ApiVersion = \"v2\";\n        private const int MaxRetries = 3;\n        public static readonly string Prefix = \"app\";\n        public event System.Action Changed;\n    }\n}\n",
        )
        .unwrap();
        let find = |name: &str| {
            result
                .definitions
                .iter()
                .find(|d| d.name == name)
                .unwrap_or_else(|| panic!("missing definition {name}"))
        };
        let api = find("ApiVersion");
        assert_eq!(api.definition_type, "Constant");
        assert_eq!(api.kind, DefKind::Property);
        assert_eq!(api.fqn.to_string(), "App.Config.ApiVersion");

        let retries = find("MaxRetries");
        assert_eq!(retries.definition_type, "Constant");
        assert_eq!(retries.fqn.to_string(), "App.Config.MaxRetries");

        let prefix = find("Prefix");
        assert_eq!(prefix.definition_type, "Field");
        assert_eq!(prefix.fqn.to_string(), "App.Config.Prefix");

        let changed = find("Changed");
        assert_eq!(changed.definition_type, "Event");
        assert_eq!(changed.fqn.to_string(), "App.Config.Changed");
    }

    #[test]
    fn multi_declarator_fields_and_constants() {
        let result = parse(
            "namespace App {\n    public class Multi {\n        public const int A = 1, B = 2, C = 3;\n        public int X, Y;\n        public event System.Action Started, Stopped;\n    }\n}\n",
        )
        .unwrap();
        let find = |name: &str| {
            result
                .definitions
                .iter()
                .find(|d| d.name == name)
                .unwrap_or_else(|| panic!("missing definition {name}"))
        };
        for name in ["A", "B", "C"] {
            let def = find(name);
            assert_eq!(def.definition_type, "Constant");
            assert_eq!(def.fqn.to_string(), format!("App.Multi.{name}"));
        }
        for name in ["X", "Y"] {
            let def = find(name);
            assert_eq!(def.definition_type, "Field");
            assert_eq!(def.fqn.to_string(), format!("App.Multi.{name}"));
        }
        for name in ["Started", "Stopped"] {
            let def = find(name);
            assert_eq!(def.definition_type, "Event");
            assert_eq!(def.fqn.to_string(), format!("App.Multi.{name}"));
        }
    }

    #[test]
    fn enum_members() {
        let result = parse("public enum Direction { North, South, East, West }\n").unwrap();
        let names: Vec<&str> = result.definitions.iter().map(|d| d.name.as_str()).collect();
        assert!(names.contains(&"North"));
        assert!(names.contains(&"West"));
    }

    #[test]
    fn record_declaration() {
        let result = parse("public record Person(string Name, int Age);\n").unwrap();
        let person = result
            .definitions
            .iter()
            .find(|d| d.name == "Person")
            .unwrap();
        assert_eq!(person.kind, DefKind::Class);
    }

    #[test]
    fn constructor_declaration() {
        let result = parse("public class Foo {\n    public Foo(int x) {}\n}\n").unwrap();
        let ctor = result
            .definitions
            .iter()
            .find(|d| d.kind == DefKind::Constructor);
        assert!(ctor.is_some(), "should find constructor");
    }
}
