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

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LangEntry {
    extensions: Vec<String>,
    #[serde(default)]
    file_names: Option<FileNames>,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default)]
    embeds: Vec<SupportLang>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FileNames {
    #[serde(default)]
    exact: Vec<String>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default)]
    suffixes: Vec<String>,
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

    pub fn group(self) -> &'static str {
        GROUPS
            .iter()
            .find(|(_, members)| members.contains(&self))
            .map_or_else(|| self.into(), |(name, _)| name.as_str())
    }

    pub fn from_group(name: &str) -> Option<Self> {
        match GROUPS.get(name) {
            Some(members) => members.first().copied(),
            None => all_languages()
                .map(|(lang, _)| lang)
                .find(|lang| <&str>::from(*lang) == name),
        }
    }

    pub fn group_members(self) -> Vec<Self> {
        GROUPS
            .get(self.group())
            .map_or_else(|| vec![self], Clone::clone)
    }

    pub fn from_alias(s: &str) -> Option<Self> {
        let lower = s.to_ascii_lowercase();
        all_languages()
            .find(|(_, entry)| entry.aliases.iter().any(|a| *a == lower))
            .map(|(lang, _)| lang)
            .or_else(|| Self::from_extension(&lower))
    }
}

pub struct CodeGraph {
    project: Option<crate::frontend::project::ProjectTree>,
    routes: Vec<(SupportLang, bool)>,
}

impl CodeGraph {
    pub fn languages(languages: &[SupportLang]) -> Self {
        CodeGraph {
            project: None,
            routes: languages.iter().map(|&l| (l, true)).collect(),
        }
    }

    pub fn engine(group: &str) -> tree_vm::EngineBuilder {
        let members = GROUPS
            .get(group)
            .cloned()
            .unwrap_or_else(|| SupportLang::from_group(group).into_iter().collect());
        let embedded: Vec<SupportLang> = members
            .iter()
            .flat_map(|m| entry(*m).embeds.iter().copied())
            .filter(|l| !members.contains(l))
            .collect();
        let routes = members
            .iter()
            .map(|&m| (m, true))
            .chain(embedded.into_iter().map(|l| (l, false)))
            .collect();
        let frontend = CodeGraph {
            project: Some(crate::frontend::project::ProjectTree::default()),
            routes,
        };
        crate::modules::mount(tree_vm::Engine::builder())
            .frontend(frontend)
            .rules(
                crate::config::source("config/pipeline.yaml", crate::config::PIPELINE),
                crate::config::modules(),
            )
    }
}

impl tree_vm::ext::Frontend for CodeGraph {
    fn scopes(&self) -> Vec<tree_vm::ext::Scope> {
        self.routes
            .iter()
            .map(|&(language, reads)| tree_vm::ext::Scope {
                name: Some(language.into()),
                reads,
            })
            .collect()
    }

    fn sets(&self) -> Vec<&'static str> {
        self.project.iter().map(|_| "project").collect()
    }

    fn route(&self, label: &str) -> Option<usize> {
        let language = SupportLang::from_path(label)?;
        self.routes
            .iter()
            .position(|&(l, reads)| reads && l == language)
    }

    fn candidate(&self, label: &str) -> bool {
        SupportLang::from_path(label).is_some()
    }

    fn in_set(&self, label: &str) -> bool {
        self.project.as_ref().is_some_and(|p| p.accepts(label))
    }

    fn named(&self, name: &str) -> Option<usize> {
        let language = SupportLang::from_alias(name)?;
        self.routes.iter().position(|&(l, _)| l == language)
    }

    fn load(
        &mut self,
        _: &str,
        settings: &dyn Fn(&str) -> Vec<Vec<String>>,
    ) -> Result<(), tree_vm::Error> {
        match &mut self.project {
            Some(project) => project.load(settings),
            None => Ok(()),
        }
    }

    fn build(
        &self,
        route: tree_vm::ext::Route<'_>,
        inputs: &[tree_vm::ext::Input<'_>],
        vocab: tree_vm::ext::Vocab<'_>,
        config: &tree_vm::Config,
        limits: &tree_vm::Meter,
    ) -> Result<(tree_vm::ext::TreeBuilder, Option<tree_vm::ext::Stop>), tree_vm::ext::Stop> {
        match route {
            tree_vm::ext::Route::Set(_) => {
                let project = self
                    .project
                    .as_ref()
                    .expect("a project set has a project frontend");
                Ok((project.tree(inputs, vocab), None))
            }
            tree_vm::ext::Route::Input(at) => {
                let [input] = inputs else {
                    unreachable!("a per-input route builds one input")
                };
                crate::frontend::build(self.routes[at].0, *input, vocab, config, limits)
            }
        }
    }

    fn frozen(&self, label: &str, vocab: tree_vm::ext::Vocab<'_>) -> Vec<(u32, u32)> {
        SupportLang::from_path(label)
            .map(|language| (vocab.sym("language"), vocab.sym(language.into())))
            .into_iter()
            .collect()
    }
}
