use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use code_graph_incremental::treesitter::SupportLang;
use orbit_utils::vfs::{Limits, Options, Vfs, sources::Diff};
use orbit_utils::vfs_policies::CodePolicy;
use rustc_hash::FxHashSet;

use crate::workspace;

const MAX_FILE_BYTES: u64 = 5_000_000;
const MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

pub(super) type Repository = Arc<Vfs<()>>;

pub(super) fn directory(root: &Path) -> Result<Repository> {
    let mut paths = workspace::git_index_files(root)?;
    paths.retain(|path| under_real_directories(root, path));
    load(Diff { root, paths })
}

fn under_real_directories(root: &Path, path: &str) -> bool {
    Path::new(path)
        .ancestors()
        .skip(1)
        .filter(|parent| !parent.as_os_str().is_empty())
        .all(|parent| std::fs::symlink_metadata(root.join(parent)).is_ok_and(|meta| meta.is_dir()))
}

pub(super) fn paths(root: &Path, paths: Vec<String>) -> Result<Repository> {
    load(Diff { root, paths })
}

fn load(source: impl orbit_utils::vfs::Source) -> Result<Repository> {
    Ok(Arc::new(Vfs::load(
        source,
        CodePolicy,
        Limits {
            file_bytes: Some(MAX_FILE_BYTES),
            resident_bytes: Some(MEMORY_BUDGET_BYTES),
            ..Limits::default()
        },
        Options::default(),
    )?))
}

pub(super) struct Group {
    pub language: SupportLang,
    pub paths: Vec<String>,
    pub placeholders: FxHashSet<String>,
}

pub(super) fn links_to_any_file(family: SupportLang) -> bool {
    family.family() == SupportLang::Markdown.family()
}

pub(super) fn split(
    repository: &Vfs<()>,
    owner: Option<SupportLang>,
    known: &[SupportLang],
) -> BTreeMap<&'static str, Group> {
    let mut families: BTreeMap<&'static str, (SupportLang, Vec<String>)> = BTreeMap::new();
    let mut unparsed = Vec::new();
    for file in repository.files() {
        let language = file.keeps().then(|| parsed_language(&file.path)).flatten();
        match language {
            Some(language) => families
                .entry(language.family())
                .or_insert_with(|| (language.family_members()[0], Vec::new()))
                .1
                .push(file.path.to_string()),
            None => unparsed.push(file.path.to_string()),
        }
    }
    let owner = owner.or_else(|| families.values().next().map(|(family, _)| *family));
    for (family, paths) in families.values_mut() {
        if Some(*family) == owner {
            continue;
        }
        let names = manifests(*family);
        paths.extend(
            unparsed
                .iter()
                .filter(|path| names.iter().any(|name| file_name(path) == name))
                .cloned(),
        );
    }
    if let Some(owner) = owner.filter(|_| !unparsed.is_empty()) {
        families
            .entry(owner.family())
            .or_insert_with(|| (owner, Vec::new()))
            .1
            .append(&mut unparsed);
    }
    for language in known {
        if links_to_any_file(*language) {
            families
                .entry(language.family())
                .or_insert_with(|| (*language, Vec::new()));
        }
    }
    families
        .into_iter()
        .map(|(name, (language, mut paths))| {
            let mut placeholders = FxHashSet::default();
            if links_to_any_file(language) {
                let owned: FxHashSet<&str> = paths.iter().map(String::as_str).collect();
                let others: Vec<String> = repository
                    .files()
                    .map(|file| file.path.to_string())
                    .filter(|path| !owned.contains(path.as_str()))
                    .collect();
                placeholders.extend(others.iter().cloned());
                paths.extend(others);
            }
            (
                name,
                Group {
                    language,
                    paths,
                    placeholders,
                },
            )
        })
        .collect()
}

pub(super) fn owned_files<'a>(
    family: SupportLang,
    owner: Option<SupportLang>,
    labels: impl Iterator<Item = &'a str>,
) -> usize {
    let owned = |label: &str| match parsed_language(label) {
        Some(language) => language.family() == family.family(),
        None => Some(family) == owner,
    };
    match links_to_any_file(family) {
        true => labels.filter(|label| owned(label)).count(),
        false => labels.count(),
    }
}

fn manifests(family: SupportLang) -> Vec<String> {
    code_graph_incremental::Env::for_lang(family)
        .map(|env| {
            env.resolve
                .config
                .parse_files
                .iter()
                .map(|file| file.name.clone())
                .collect()
        })
        .unwrap_or_default()
}

fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

pub(super) fn readers(
    path: &str,
    owner: Option<SupportLang>,
    families: &[SupportLang],
) -> Vec<SupportLang> {
    if let Some(language) = parsed_language(path) {
        return vec![language.family_members()[0]];
    }
    families
        .iter()
        .copied()
        .filter(|family| {
            Some(*family) == owner
                || manifests(*family)
                    .iter()
                    .any(|name| file_name(path) == name)
        })
        .collect()
}

pub(super) fn split_removed(
    paths: Vec<String>,
    owner: Option<SupportLang>,
    families: &[SupportLang],
) -> BTreeMap<&'static str, Group> {
    let readers: Vec<_> = families
        .iter()
        .filter(|family| Some(**family) != owner)
        .map(|family| (family.family(), manifests(*family)))
        .collect();
    let mut removed: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
    for path in &paths {
        if let Some(language) = parsed_language(path) {
            removed
                .entry(language.family())
                .or_default()
                .push(path.clone());
            continue;
        }
        for (family, names) in &readers {
            if names.iter().any(|name| file_name(path) == name) {
                removed.entry(family).or_default().push(path.clone());
            }
        }
        if let Some(owner) = owner {
            removed
                .entry(owner.family())
                .or_default()
                .push(path.clone());
        }
    }
    let mut groups: BTreeMap<&'static str, Group> = removed
        .into_iter()
        .filter_map(|(name, paths)| {
            let language = SupportLang::from_family(name)?;
            Some((
                name,
                Group {
                    language,
                    paths,
                    placeholders: FxHashSet::default(),
                },
            ))
        })
        .collect();
    for language in families.iter().filter(|family| links_to_any_file(**family)) {
        let group = groups.entry(language.family()).or_insert_with(|| Group {
            language: *language,
            paths: Vec::new(),
            placeholders: FxHashSet::default(),
        });
        let owned: FxHashSet<String> = group.paths.iter().cloned().collect();
        for path in paths.iter().filter(|path| !owned.contains(*path)) {
            group.paths.push(path.clone());
            group.placeholders.insert(path.clone());
        }
    }
    groups
}

fn parsed_language(path: &str) -> Option<SupportLang> {
    SupportLang::from_path(path).filter(|language| language.has_rules())
}
