#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    serde::Deserialize,
    strum::IntoStaticStr,
    strum::EnumString,
)]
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

/// A language's files, from the `files:` block of its module's header.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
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
struct ModuleFile {
    module: ModuleHead,
}

#[derive(serde::Deserialize)]
struct ModuleHead {
    name: String,
    files: Option<LangEntry>,
}

/// Every language whose module declares `files:`, in module path order.
static LANGUAGES: std::sync::LazyLock<Vec<(SupportLang, LangEntry)>> =
    std::sync::LazyLock::new(|| {
        crate::config::modules()
            .iter()
            .filter_map(|(path, yaml)| {
                let file: ModuleFile = orbit_utils::yaml::from_str(yaml)
                    .unwrap_or_else(|e| panic!("{path}: module header: {e}"));
                let files = file.module.files?;
                let lang = file
                    .module
                    .name
                    .parse()
                    .unwrap_or_else(|_| panic!("{path}: {} is no language", file.module.name));
                Some((lang, files))
            })
            .collect()
    });

/// Groups of languages that index together, from `config/groups.yaml`.
static GROUPS: std::sync::LazyLock<std::collections::BTreeMap<String, Vec<SupportLang>>> =
    std::sync::LazyLock::new(|| {
        orbit_utils::yaml::from_str(include_str!("../config/groups.yaml"))
            .expect("failed to parse groups.yaml")
    });

pub fn all_languages() -> impl Iterator<Item = (SupportLang, &'static LangEntry)> {
    LANGUAGES.iter().map(|(l, e)| (*l, e))
}

fn entry(lang: SupportLang) -> &'static LangEntry {
    all_languages()
        .find(|(l, _)| *l == lang)
        .map(|(_, e)| e)
        .unwrap_or_else(|| panic!("{lang:?}: no module declares its files"))
}

impl SupportLang {
    pub fn from_extension(ext: &str) -> Option<Self> {
        all_languages()
            .find(|(_, entry)| entry.extensions.iter().any(|e| e == ext))
            .map(|(lang, _)| lang)
    }

    pub fn from_path(path: &str) -> Option<Self> {
        let extension = std::path::Path::new(path)
            .extension()
            .and_then(|e| e.to_str());
        if let Some(lang) = extension.and_then(Self::from_extension) {
            return Some(lang);
        }
        let name = path.rsplit('/').next().unwrap_or(path);
        all_languages()
            .find(|(_, entry)| entry.file_names.as_ref().is_some_and(|f| f.matches(name)))
            .map(|(lang, _)| lang)
    }

    /// The group this language indexes with, from `config/groups.yaml`; a
    /// language in none stands alone under its own name.
    pub fn group(self) -> &'static str {
        GROUPS
            .iter()
            .find(|(_, members)| members.contains(&self))
            .map_or_else(|| self.into(), |(name, _)| name.as_str())
    }

    /// The language that stands for a group name (`js_ts`, `rust`): the
    /// group's first member, or the language itself.
    pub fn from_group(name: &str) -> Option<Self> {
        match GROUPS.get(name) {
            Some(members) => members.first().copied(),
            None => all_languages()
                .map(|(lang, _)| lang)
                .find(|lang| <&str>::from(*lang) == name),
        }
    }

    /// The group's members in declared order; a standalone language alone.
    pub fn group_members(self) -> Vec<Self> {
        GROUPS
            .get(self.group())
            .map_or_else(|| vec![self], Clone::clone)
    }

    /// Resolve a language from a user-provided string like "js", "python", "rs", "typescript":
    /// its module's aliases first, then its extensions.
    pub fn from_alias(s: &str) -> Option<Self> {
        let lower = s.to_ascii_lowercase();
        all_languages()
            .find(|(_, entry)| entry.aliases.iter().any(|a| *a == lower))
            .map(|(lang, _)| lang)
            .or_else(|| Self::from_extension(&lower))
    }
}

/// The code graph client: the engines it builds and its hooks into a run.
pub struct CodeGraph;

impl CodeGraph {
    /// The code-indexing engine for `group`, a group of `config/groups.yaml`
    /// or a language standing alone: a source per member in declared order,
    /// each running its language's modules, one per language the members
    /// embed, and the project tree, over the code pipeline.
    pub fn engine(group: &str) -> rule_engine::EngineBuilder {
        let members = GROUPS
            .get(group)
            .cloned()
            .unwrap_or_else(|| SupportLang::from_group(group).into_iter().collect());
        let rules = rule_engine::PipelineSource {
            pipeline: crate::config::source("config/pipeline.yaml", crate::config::PIPELINE),
            modules: crate::config::modules(),
        };
        let embedded: Vec<SupportLang> = members
            .iter()
            .flat_map(|m| entry(*m).embeds.iter().copied())
            .filter(|l| !members.contains(l))
            .collect();
        let project = Box::new(crate::frontend::project::ProjectTree::default());
        let builder = crate::modules::mount(rule_engine::Engine::builder())
            .frontend(Box::new(CodeGraph))
            .rules(rules)
            .source(project, None);
        let builder = members.into_iter().fold(builder, |builder, member| {
            builder.source(crate::frontend::for_language(member), Some(member.into()))
        });
        embedded.into_iter().fold(builder, |builder, language| {
            builder.embedded(
                crate::frontend::for_language(language),
                Some(language.into()),
            )
        })
    }
}

impl rule_engine::Frontend for CodeGraph {
    fn frozen(&self, group: &mut [rule_engine::Tree], lang: &rule_engine::intern::Symbols) {
        crate::driver::tag_language(group, lang);
    }
}
