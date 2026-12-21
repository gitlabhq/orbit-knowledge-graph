use std::sync::{Arc, LazyLock};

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
    shares: Option<String>,
    #[serde(default)]
    embeds: Vec<String>,
    #[serde(default)]
    sees_all: bool,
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
        Self::all().find(|lang| lang.name() == name)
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

    pub fn embeds(self) -> &'static [String] {
        &self.0.files.embeds
    }

    pub fn sees_all(self) -> bool {
        self.0.files.sees_all
    }

    pub fn from_path(path: &str) -> Option<Self> {
        static ALL: LazyLock<Routing> = LazyLock::new(|| routing(&[]));
        (ALL.route)(path).and_then(Self::named)
    }

    pub fn from_alias(alias: &str) -> Option<Self> {
        let lower = alias.to_ascii_lowercase();
        Self::all()
            .find(|lang| lang.0.files.aliases.contains(&lower))
            .or_else(|| Self::all().find(|lang| lang.extensions().contains(&lower)))
    }

    pub fn group(self) -> &'static str {
        self.0.files.shares.as_deref().unwrap_or(self.name())
    }

    pub fn from_group(name: &str) -> Option<Self> {
        Self::all().find(|lang| lang.group() == name)
    }

    pub fn group_members(self) -> Vec<Self> {
        Self::all()
            .filter(|lang| lang.group() == self.group())
            .collect()
    }
}

pub fn members(group: &str) -> Vec<&'static str> {
    Language::all()
        .filter(|lang| lang.group() == group)
        .map(Language::name)
        .collect()
}

#[derive(Clone, Debug)]
pub struct Route {
    pub name: String,
    pub embeds: Vec<String>,
    pub sees: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct WholeSet {
    pub name: String,
    pub group: String,
    pub scopes: Vec<String>,
}

pub type RouteFn = Arc<dyn Fn(&str) -> Option<&'static str> + Send + Sync>;

#[derive(Clone)]
pub struct Routing {
    pub routes: Vec<Route>,
    pub sets: Vec<WholeSet>,
    pub route: RouteFn,
}

pub fn routing(enabled: &[&str]) -> Routing {
    let project_name = |lang: Language| format!("project.{}", lang.group());
    let routes = Language::all()
        .map(|lang| Route {
            name: lang.name().into(),
            embeds: lang.0.files.embeds.clone(),
            sees: members(lang.group()).into_iter().map(Into::into).collect(),
        })
        .collect();
    let by_extension = Language::all().map(|lang| Rule {
        route: lang.name(),
        any: lang
            .extensions()
            .iter()
            .cloned()
            .map(Pattern::Tail)
            .collect(),
        except: Vec::new(),
    });
    let by_name = Language::all().filter_map(|lang| {
        let names = lang.0.files.file_names.as_ref()?;
        let any = names
            .exact
            .iter()
            .cloned()
            .map(Pattern::Is)
            .chain(names.prefixes.iter().cloned().map(Pattern::Starts))
            .chain(names.suffixes.iter().cloned().map(Pattern::Ends))
            .collect();
        let except = names
            .ignored_extensions
            .iter()
            .map(|ext| Pattern::Ends(format!(".{ext}")))
            .collect();
        Some(Rule {
            route: lang.name(),
            any,
            except,
        })
    });
    let mut sets: Vec<WholeSet> = Vec::new();
    for lang in Language::all() {
        let name = project_name(lang);
        match sets.iter_mut().find(|set| set.name == name) {
            Some(set) => set.scopes.push(lang.name().into()),
            None => sets.push(WholeSet {
                name,
                group: lang.group().into(),
                scopes: vec![lang.name().into()],
            }),
        }
    }
    sets.sort_by(|a, b| a.name.cmp(&b.name));
    let rules: Vec<Rule> = by_extension.chain(by_name).collect();
    let enabled: Vec<String> = enabled.iter().map(|&name| name.into()).collect();
    let route = move |path: &str| {
        let hit = |pat: &Pattern| pat.hit(path);
        rules
            .iter()
            .filter(|rule| enabled.is_empty() || enabled.iter().any(|name| name == rule.route))
            .find(|rule| rule.any.iter().any(hit) && !rule.except.iter().any(hit))
            .map(|rule| rule.route)
    };
    Routing {
        routes,
        sets,
        route: Arc::new(route),
    }
}

enum Pattern {
    Tail(String),
    Is(String),
    Starts(String),
    Ends(String),
}

struct Rule {
    route: &'static str,
    any: Vec<Pattern>,
    except: Vec<Pattern>,
}

impl Pattern {
    fn hit(&self, path: &str) -> bool {
        let base = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
        match self {
            Pattern::Tail(ext) => base.rsplit_once('.').is_some_and(|(_, tail)| tail == ext),
            Pattern::Is(exact) => base == *exact,
            Pattern::Starts(prefix) => base.starts_with(prefix.as_str()),
            Pattern::Ends(suffix) => base.ends_with(suffix.as_str()),
        }
    }
}
