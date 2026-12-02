use std::collections::BTreeMap;
use std::sync::LazyLock;

use crate::frontend::Grammar;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Files {
    extensions: Vec<String>,
    grammar: String,
    #[serde(default)]
    file_names: Option<FileNames>,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default)]
    embeds: Vec<String>,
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

#[derive(serde::Deserialize)]
struct ModuleFile {
    module: ModuleHead,
}

#[derive(serde::Deserialize)]
struct ModuleHead {
    name: String,
    files: Option<Files>,
}

struct Entry {
    name: String,
    files: Files,
    grammar: &'static Grammar,
}

static LANGUAGES: LazyLock<Vec<Entry>> = LazyLock::new(|| {
    crate::config::modules()
        .iter()
        .filter_map(|(path, yaml)| {
            let file: ModuleFile = orbit_utils::yaml::from_str(yaml)
                .unwrap_or_else(|e| panic!("{path}: module header: {e}"));
            let files = file.module.files?;
            let grammar = crate::frontend::grammar(&files.grammar)
                .unwrap_or_else(|| panic!("{path}: no frontend named {}", files.grammar));
            Some(Entry {
                name: file.module.name,
                files,
                grammar,
            })
        })
        .collect()
});

static GROUPS: LazyLock<BTreeMap<String, Vec<String>>> = LazyLock::new(|| {
    orbit_utils::yaml::from_str(include_str!("../config/groups.yaml"))
        .expect("failed to parse groups.yaml")
});

#[derive(Clone, Copy)]
pub struct Language(&'static Entry);

impl PartialEq for Language {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0, other.0)
    }
}

impl Eq for Language {}

impl std::hash::Hash for Language {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.name.hash(state);
    }
}

impl std::fmt::Debug for Language {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.name)
    }
}

impl Language {
    pub fn all() -> impl Iterator<Item = Self> {
        LANGUAGES.iter().map(Language)
    }

    pub fn named(name: &str) -> Option<Self> {
        Self::all().find(|l| l.name() == name)
    }

    pub fn name(self) -> &'static str {
        &self.0.name
    }

    pub fn extensions(self) -> &'static [String] {
        &self.0.files.extensions
    }

    pub fn grammar(self) -> &'static Grammar {
        self.0.grammar
    }

    fn from_extension(ext: &str) -> Option<Self> {
        Self::all().find(|l| l.extensions().iter().any(|e| e == ext))
    }

    pub fn from_path(path: &str) -> Option<Self> {
        let extension = std::path::Path::new(path)
            .extension()
            .and_then(|e| e.to_str());
        if let Some(lang) = extension.and_then(Self::from_extension) {
            return Some(lang);
        }
        let name = path.rsplit('/').next().unwrap_or(path);
        Self::all().find(|l| {
            l.0.files
                .file_names
                .as_ref()
                .is_some_and(|f| f.matches(name))
        })
    }

    pub fn from_alias(s: &str) -> Option<Self> {
        let lower = s.to_ascii_lowercase();
        Self::all()
            .find(|l| l.0.files.aliases.iter().any(|a| *a == lower))
            .or_else(|| Self::from_extension(&lower))
    }

    pub fn group(self) -> &'static str {
        GROUPS
            .iter()
            .find(|(_, members)| members.iter().any(|m| *m == self.0.name))
            .map_or(self.name(), |(name, _)| name.as_str())
    }

    pub fn from_group(name: &str) -> Option<Self> {
        match GROUPS.get(name) {
            Some(members) => members.first().and_then(|m| Self::named(m)),
            None => Self::named(name),
        }
    }

    pub fn group_members(self) -> Vec<Self> {
        match GROUPS.get(self.group()) {
            Some(members) => members.iter().filter_map(|m| Self::named(m)).collect(),
            None => vec![self],
        }
    }

    fn embeds(self) -> impl Iterator<Item = Self> {
        (self.0.files.embeds.iter()).map(move |e| {
            Self::named(e).unwrap_or_else(|| panic!("{self:?} embeds unknown module {e}"))
        })
    }
}

pub struct CodeGraph {
    project: Option<crate::frontend::project::ProjectTree>,
    routes: Vec<(Language, bool)>,
}

impl CodeGraph {
    pub fn languages(languages: &[Language]) -> Self {
        CodeGraph {
            project: None,
            routes: languages.iter().map(|&l| (l, true)).collect(),
        }
    }

    pub fn engine(group: &str) -> tree_vm::EngineBuilder {
        let members = match Language::from_group(group) {
            Some(first) => first.group_members(),
            None => Vec::new(),
        };
        let embedded: Vec<Language> = (members.iter())
            .flat_map(|m| m.embeds())
            .filter(|l| !members.contains(l))
            .collect();
        let routes = (members.iter().map(|&m| (m, true)))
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
        (self.routes.iter())
            .map(|&(language, reads)| tree_vm::ext::Scope {
                name: Some(language.name()),
                reads,
            })
            .collect()
    }

    fn sets(&self) -> Vec<&'static str> {
        self.project.iter().map(|_| "project").collect()
    }

    fn route(&self, label: &str) -> Option<usize> {
        let language = Language::from_path(label)?;
        (self.routes.iter()).position(|&(l, reads)| reads && l == language)
    }

    fn candidate(&self, label: &str) -> bool {
        Language::from_path(label).is_some()
    }

    fn in_set(&self, label: &str) -> bool {
        self.project.as_ref().is_some_and(|p| p.accepts(label))
    }

    fn named(&self, name: &str) -> Option<usize> {
        let language = Language::from_alias(name)?;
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
                let grammar = self.routes[at].0.grammar();
                grammar.build(*input, vocab, config.max_tree_depth, limits)
            }
        }
    }

    fn frozen(&self, label: &str, vocab: tree_vm::ext::Vocab<'_>) -> Vec<(u32, u32)> {
        Language::from_path(label)
            .map(|language| (vocab.sym("language"), vocab.sym(language.name())))
            .into_iter()
            .collect()
    }
}
