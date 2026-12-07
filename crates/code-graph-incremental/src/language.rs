use std::sync::LazyLock;

use tree_vm::{Axis, Content, Input, NodeSpec, Stop, Tree};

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
    /// The project tree this language's files read, when several languages share one.
    #[serde(default)]
    shares: Option<String>,
    /// The languages whose blocks this language's files mount.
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

    /// The language whose route claims `path` when every route is enabled.
    pub fn from_path(path: &str) -> Option<Self> {
        static ALL: LazyLock<tree_vm::Routing> = LazyLock::new(|| routing(&[]));
        (ALL.route)(path).and_then(Self::named)
    }

    pub fn from_alias(s: &str) -> Option<Self> {
        let lower = s.to_ascii_lowercase();
        Self::all()
            .find(|l| l.0.files.aliases.contains(&lower))
            .or_else(|| Self::all().find(|l| l.extensions().contains(&lower)))
    }

    /// The name of the languages that share this one's project tree.
    pub fn group(self) -> &'static str {
        self.0.files.shares.as_deref().unwrap_or(self.name())
    }

    pub fn from_group(name: &str) -> Option<Self> {
        Self::all().find(|l| l.group() == name)
    }

    pub fn group_members(self) -> Vec<Self> {
        Self::all().filter(|l| l.group() == self.group()).collect()
    }
}

/// The languages that share `group`'s project tree.
pub fn members(group: &str) -> Vec<&'static str> {
    (Language::all().filter(|l| l.group() == group))
        .map(Language::name)
        .collect()
}

/// Routes each language's files to it, extensions before names, and each group of languages to
/// one project tree; `enabled` names the languages that claim files, or all when empty.
pub fn routing(enabled: &[&str]) -> tree_vm::Routing {
    use tree_vm::{Route, WholeSet};
    let project = |l: Language| format!("project.{}", l.group());
    let routes = Language::all()
        .map(|l| Route {
            name: l.name().into(),
            reads: vec![project(l)],
            embeds: l.0.files.embeds.clone(),
            sees: members(l.group()).into_iter().map(Into::into).collect(),
        })
        .collect();
    let by_extension = Language::all().map(|l| Rule {
        route: l.name(),
        any: l.extensions().iter().cloned().map(Pattern::Tail).collect(),
        except: Vec::new(),
    });
    let by_name = Language::all().filter_map(|l| {
        let names = l.0.files.file_names.as_ref()?;
        let any = (names.exact.iter().cloned().map(Pattern::Is))
            .chain(names.prefixes.iter().cloned().map(Pattern::Starts))
            .chain(names.suffixes.iter().cloned().map(Pattern::Ends))
            .collect();
        let except = (names.ignored_extensions.iter())
            .map(|e| Pattern::Ends(format!(".{e}")))
            .collect();
        Some(Rule {
            route: l.name(),
            any,
            except,
        })
    });
    let mut sets: Vec<WholeSet> = Vec::new();
    for l in Language::all() {
        match sets.iter_mut().find(|s| s.name == project(l)) {
            Some(set) => set.scopes.push(l.name().into()),
            None => sets.push(WholeSet {
                name: project(l),
                of: "project".into(),
                scopes: vec![l.name().into()],
            }),
        }
    }
    sets.sort_by(|a, b| a.name.cmp(&b.name));
    let rules: Vec<Rule> = by_extension.chain(by_name).collect();
    let enabled: Vec<String> = enabled.iter().map(|&l| l.into()).collect();
    let route = move |path: &str| {
        let hit = |p: &Pattern| p.hit(path);
        (rules.iter())
            .filter(|r| enabled.is_empty() || enabled.iter().any(|e| e == r.route))
            .find(|r| r.any.iter().any(hit) && !r.except.iter().any(hit))
            .map(|r| r.route)
    };
    tree_vm::Routing {
        routes,
        sets,
        route: std::sync::Arc::new(route),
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
            Pattern::Tail(e) => base.rsplit_once('.').is_some_and(|(_, x)| x == e),
            Pattern::Is(s) => base == *s,
            Pattern::Starts(s) => base.starts_with(s.as_str()),
            Pattern::Ends(s) => base.ends_with(s.as_str()),
        }
    }
}

/// An engine over every language, with `enabled` naming the languages that claim files.
pub fn engine(enabled: &[&str]) -> tree_vm::EngineBuilder {
    crate::modules::mount(tree_vm::Engine::builder())
        .frontend(CodeGraph::default())
        .rules(tree_vm::PipelineSource {
            pipeline: crate::config::source("config/pipeline.yaml", crate::config::PIPELINE),
            modules: crate::config::modules(),
            routing: routing(enabled),
        })
}

/// Builds language trees, each project tree, and failure placeholders.
#[derive(Default)]
pub struct CodeGraph {
    projects: rustc_hash::FxHashMap<String, crate::frontend::project::ProjectTree>,
}

impl tree_vm::Frontend for CodeGraph {
    fn load(
        &mut self,
        set: &str,
        settings: &dyn Fn(&str) -> Vec<Vec<String>>,
    ) -> Result<(), tree_vm::Error> {
        let mut project = crate::frontend::project::ProjectTree::default();
        project.load(settings)?;
        self.projects.insert(set.into(), project);
        Ok(())
    }

    fn joins(&self, set: &str, name: &str) -> bool {
        self.projects.get(set).is_some_and(|p| p.accepts(name))
    }

    fn build(
        &self,
        grammar: &str,
        inputs: &[Input<'_>],
        config: &tree_vm::Config,
        limits: &tree_vm::Meter,
    ) -> Result<(Tree, Option<Stop>), Stop> {
        if let Some(project) = self.projects.get(grammar) {
            return Ok((project.tree(inputs), None));
        }
        let [input] = inputs else {
            unreachable!("a per-input grammar builds one input")
        };
        if grammar == "failures" {
            return Ok((failed(input), None));
        }
        let language = Language::named(grammar)
            .or_else(|| Language::from_alias(grammar))
            .ok_or_else(|| Stop::new("unknown_frontend", input.name, Axis::Fail, 0, 0))?;
        let (mut tree, cut) = (language.grammar()).build(*input, config.max_tree_depth, limits)?;
        tree.grammar(language.name());
        Ok((tree, cut))
    }
}

fn failed(input: &Input<'_>) -> Tree {
    let root = NodeSpec {
        kind: tree_vm::intern("__failed"),
        named: true,
        sym: tree_vm::intern(input.name),
        end: input.bytes as u32,
        ..Default::default()
    };
    let mut tree = Tree::new(1, root, input.name, "");
    let at = tree.root;
    if let Content::Skipped(reason) = input.content
        && !reason.is_empty()
    {
        tree.set_tag(
            at,
            tree_vm::intern("reason"),
            tree_vm::Val::Sym(tree_vm::intern(reason)),
        );
    }
    if let Some(language) = input.grammar {
        tree.set_tag(
            at,
            tree_vm::intern("language"),
            tree_vm::Val::Sym(tree_vm::intern(language)),
        );
    }
    tree
}
