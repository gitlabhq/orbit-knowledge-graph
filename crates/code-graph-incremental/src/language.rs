#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Deserialize, strum::IntoStaticStr)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase")]
pub enum SupportLang {
    Bash,
    C,
    Cpp,
    #[serde(rename = "csharp")]
    CSharp,
    Dockerfile,
    Elixir,
    Go,
    #[serde(rename = "graphql")]
    GraphQl,
    Haskell,
    Hcl,
    Java,
    JavaScript,
    Kotlin,
    Lua,
    Markdown,
    #[serde(rename = "ocaml")]
    OCaml,
    Php,
    Python,
    Ruby,
    Rust,
    Scala,
    Swift,
    TypeScript,
    Tsx,
    Vue,
    Zig,
}

#[derive(serde::Deserialize)]
pub struct LangEntry {
    extensions: Vec<String>,
    #[serde(default)]
    file_names: Option<FileNames>,
    #[serde(default)]
    aliases: Vec<String>,
    /// Languages whose code the language's files carry, parsed in place.
    #[serde(default)]
    embeds: Vec<SupportLang>,
}

/// Case-insensitive file-name rules for languages whose files often carry no
/// language extension (`Dockerfile`, `app.Dockerfile`, `Dockerfile.dev`).
/// They apply only when the file's extension names no language.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FileNames {
    #[serde(default)]
    exact: Vec<String>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default)]
    suffixes: Vec<String>,
    /// Extensions that mark a template or backup, never the language itself.
    #[serde(default)]
    ignored_extensions: Vec<String>,
}

impl FileNames {
    fn matches(&self, name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        let ignored = name
            .rsplit_once('.')
            .is_some_and(|(_, ext)| self.ignored_extensions.iter().any(|i| i == ext));
        !ignored
            && (self.exact.contains(&name)
                || self.prefixes.iter().any(|p| name.starts_with(p.as_str()))
                || self.suffixes.iter().any(|s| name.ends_with(s.as_str())))
    }
}

impl LangEntry {
    pub fn extensions(&self) -> &[String] {
        &self.extensions
    }
}

#[derive(serde::Deserialize)]
struct Family {
    members: Vec<SupportLang>,
}

#[derive(serde::Deserialize)]
struct LangConfig {
    #[serde(default)]
    families: std::collections::HashMap<String, Family>,
    languages: std::collections::HashMap<SupportLang, LangEntry>,
}

pub fn all_languages() -> impl Iterator<Item = (SupportLang, &'static LangEntry)> {
    LANG_CONFIG.languages.iter().map(|(l, e)| (*l, e))
}

static LANG_CONFIG: std::sync::LazyLock<LangConfig> = std::sync::LazyLock::new(|| {
    let yaml = include_str!("../config/languages.yaml");
    orbit_utils::yaml::from_str(yaml).expect("failed to parse languages.yaml")
});

/// The language's rule file: its own, or else the first its family has.
pub fn lang_yaml(language: SupportLang) -> &'static str {
    let rules = crate::config::sources("langs", crate::config::LANGS);
    let named = |lang: SupportLang| {
        let name: &str = lang.into();
        rules
            .iter()
            .find(|(file, _)| *file == name)
            .map(|(_, text)| *text)
    };
    named(language)
        .or_else(|| language.family_members().into_iter().find_map(named))
        .unwrap_or_else(|| panic!("no rule file for {language:?}"))
}

impl SupportLang {
    pub fn from_extension(ext: &str) -> Option<Self> {
        for (lang, entry) in &LANG_CONFIG.languages {
            if entry.extensions.iter().any(|e| e == ext) {
                return Some(*lang);
            }
        }
        None
    }

    pub fn from_path(path: &str) -> Option<Self> {
        let extension = std::path::Path::new(path)
            .extension()
            .and_then(|e| e.to_str());
        if let Some(lang) = extension.and_then(Self::from_extension) {
            return Some(lang);
        }
        let name = path.rsplit('/').next().unwrap_or(path);
        LANG_CONFIG
            .languages
            .iter()
            .find(|(_, entry)| entry.file_names.as_ref().is_some_and(|f| f.matches(name)))
            .map(|(lang, _)| *lang)
    }

    /// The family this language indexes with, from `families:` in
    /// `config/languages.yaml`; a language in none stands alone under its own name.
    pub fn family(self) -> &'static str {
        LANG_CONFIG
            .families
            .iter()
            .find(|(_, f)| f.members.contains(&self))
            .map_or_else(|| self.into(), |(name, _)| name.as_str())
    }

    /// The language that stands for a family name (`js_ts`, `rust`): the
    /// family's first member, or the language itself.
    pub fn from_family(name: &str) -> Option<Self> {
        match LANG_CONFIG.families.get(name) {
            Some(family) => family.members.first().copied(),
            None => all_languages()
                .map(|(lang, _)| lang)
                .find(|lang| <&str>::from(*lang) == name),
        }
    }

    /// The family's members in declared order; a standalone language alone.
    pub fn family_members(self) -> Vec<Self> {
        LANG_CONFIG
            .families
            .get(self.family())
            .map_or_else(|| vec![self], |f| f.members.clone())
    }

    /// Resolve a language from a user-provided string like "js", "python", "rs", "typescript".
    /// Checks aliases first (from languages.yaml), then falls back to extension matching.
    pub fn from_alias(s: &str) -> Option<Self> {
        let lower = s.to_ascii_lowercase();
        for (lang, entry) in &LANG_CONFIG.languages {
            if entry.aliases.iter().any(|a| a == &lower) {
                return Some(*lang);
            }
        }
        Self::from_extension(&lower)
    }
}

impl crate::engine::Engine {
    /// The code-indexing engine for a language's family: a frontend per
    /// member, the language's own first, each with its rule file, and one per
    /// language the members embed, over the code pipeline.
    pub fn family(language: SupportLang) -> crate::engine::EngineBuilder {
        let mut members = language.family_members();
        members.sort_by_key(|&m| m != language);
        let source = crate::engine::PipelineSource {
            pipeline: crate::config::source("config/pipeline.yaml", crate::config::PIPELINE),
            rules: crate::config::sources("config/rules", crate::config::RULES),
            libs: crate::config::sources("config/lib", crate::config::LIBS),
        };
        let embedded: Vec<SupportLang> = members
            .iter()
            .flat_map(|m| LANG_CONFIG.languages[m].embeds.iter().copied())
            .filter(|l| !members.contains(l))
            .collect();
        let project = Box::new(crate::frontend::project::ProjectTree::default());
        let builder = members.into_iter().fold(
            crate::engine::Engine::builder()
                .pipeline(source)
                .set_frontend("project", project),
            |builder, member| {
                builder.frontend(
                    crate::frontend::for_language(member),
                    Some(lang_yaml(member)),
                )
            },
        );
        embedded.into_iter().fold(builder, |builder, language| {
            builder.embedded(
                crate::frontend::for_language(language),
                Some(lang_yaml(language)),
            )
        })
    }
}
